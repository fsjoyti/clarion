# Spec 003: Embeddings & Vector Store

Add local embeddings and a LanceDB vector store so stories can be retrieved by semantic similarity in later specs. Every story in DuckDB gets a vector; the two stores are kept consistent by an explicit ledger — no two-phase commit, no silent drift.

- **Package:** `clarion`
- **Type:** feature extension
- **Depends on:** spec 002 (multi-source collectors) merged
- **Review budget:** 3 new source files, 3 new test files, 1 fixture file, 2 config functions, 2 flows, 2 schema tables

---

## 1. Scope

**In:**
- `vectors/embed.py` — local `sentence-transformers` wrapper
- `vectors/store.py` — LanceDB wrapper
- `vector_keys` + `reconcile_runs` tables in DuckDB
- `embed_stories_flow` — reads unembedded stories, embeds, writes to LanceDB + ledger
- `reconcile_vectors_flow` — compares DuckDB ledger to LanceDB, reports drift
- Two new dependencies: `lancedb`, `sentence-transformers`
- Tests + one fixture file

**Not in:** grouping, LLM enrichment, ranking, digest, search API, backfill, embedding cache, OpenAI / Anthropic APIs, re-embedding policy beyond a content hash.

**Definition of done:** every row in `stories` has a matching row in `vector_keys` and a matching vector in LanceDB after `embed_stories_flow` runs twice; running it a third time reports `embedded=0`; `reconcile_vectors_flow` reports zero drift on a clean database and surfaces drift when a row is deleted directly from LanceDB.

---

## 2. Files

| File | Change |
|---|---|
| `src/clarion/vectors/__init__.py` | new (empty) |
| `src/clarion/vectors/embed.py` | new |
| `src/clarion/vectors/store.py` | new |
| `src/clarion/config.py` | +2 functions |
| `src/clarion/db/schema.sql` | +`vector_keys`, +`reconcile_runs` |
| `src/clarion/flows.py` | +2 flows |
| `src/clarion/__main__.py` | +2 subcommands |
| `pyproject.toml` | +`lancedb>=0.13`, +`sentence-transformers>=3.0` |
| `tests/test_embed.py` | new |
| `tests/test_vector_store.py` | new |
| `tests/test_reconcile.py` | new |
| `tests/fixtures/embed/stories.json` | new (10 stories) |

**Before starting:** read `collectors/hacker_news.py` and `flows.py` from spec 002. Every pattern you need (task structure, per-unit `try/except`, logging, `db_path` override for tests) is there. Do not invent a new pattern.

---

## 3. Contracts

### 3.1 Embeddings — `vectors/embed.py`

Local model, no API. `sentence-transformers/all-MiniLM-L6-v2`, 384-dim, runs on CPU in a few seconds for a batch of 10. **No OpenAI, no remote calls, ever.**

```python
EMBEDDING_MODEL: str = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIM: int = 384

def embed_texts(texts: list[str], batch_size: int = 32) -> list[list[float]]: ...
def embed_text(text: str) -> list[float]: ...
def story_to_embedding_text(story: Story) -> str: ...
Adapter rules:

story_to_embedding_text = f"{story.title}\n\n{story.summary}" if story.summary else story.title. Do not include raw or url — both add noise and vary across sources.

embed_texts is batched. A 10-story batch must not require 10 sequential model.encode() calls.

The model is loaded once per process (module-level lazy singleton). Do not reload per call.

Output is deterministic for a given model + input. Test this.

Pin the model revision via EMBEDDING_MODEL_REVISION in config (see §3.4). A silent upstream model update must not shift vectors underneath the store.

3.2 Vector store — vectors/store.py
python
class VectorRecord(BaseModel):
    idempotency_key: str
    vector: list[float]
    title: str
    source: str
    embedded_at: datetime

class VectorHit(BaseModel):
    idempotency_key: str
    score: float
    title: str
    source: str

class VectorStore:
    def __init__(self, path: str | None = None, table_name: str = "story_vectors"): ...
    def upsert(self, records: list[VectorRecord]) -> None: ...
    def search(self, query_vec: list[float], k: int = 10) -> list[VectorHit]: ...
    def delete(self, keys: list[str]) -> None: ...
    def list_keys(self) -> set[str]: ...
    def count(self) -> int: ...
Adapter rules:

Table schema: idempotency_key (string, primary key), vector (fixed-size list of 384 floats), title, source, embedded_at.

upsert uses table.merge_insert("idempotency_key").when_matched_update_all().when_not_matched_insert_all(). Not append. Idempotent by construction.

search returns VectorHit sorted by descending cosine score. k defaults to 10.

list_keys returns a set — used by reconcile. Must not require loading vectors.

path defaults to config.get_lancedb_path(). Tests pass a temp dir.

The store is the only writer to LanceDB. embed_stories_flow is the only caller of store.upsert. Enforced by convention; do not add another writer.

3.3 DuckDB schema additions
sql
CREATE TABLE IF NOT EXISTS vector_keys (
    idempotency_key VARCHAR PRIMARY KEY,
    content_hash    VARCHAR NOT NULL,
    embedded_at     TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS reconcile_runs (
    run_id           VARCHAR PRIMARY KEY,
    started_at       TIMESTAMP NOT NULL,
    finished_at      TIMESTAMP,
    duckdb_count     INTEGER,
    lancedb_count    INTEGER,
    drift_detected   BOOLEAN NOT NULL,
    missing_in_store JSON,
    orphan_in_store  JSON
);
content_hash = sha256(f"{story.title}\n{story.summary or ''}"). It is the only thing that triggers re-embedding: if a story's title or summary changes, its content_hash changes, and the embed flow re-embeds it. first_seen_at and last_seen_at changes do not.

3.4 Config additions
python
def get_lancedb_path() -> str: ...
    # env LANCEDB_PATH, default "./data/lancedb"

def get_embedding_model_revision() -> str: ...
    # env EMBEDDING_MODEL_REVISION, default "main"
    # pinning a SHA in env overrides; "main" is the dev default
Read env at call time, not import time — same rule as spec 002.

3.5 Two new flows in flows.py
python
def _run_embed(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Reads stories, computes content_hash, selects those whose hash
    is missing from vector_keys or differs from the stored one, embeds,
    upserts to LanceDB, writes ledger. Returns inserted/updated/skipped."""
    ...

@flow(name="embed-stories")
def embed_stories_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]: ...

def _run_reconcile(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]: ...

@flow(name="reconcile-vectors")
def reconcile_vectors_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]: ...
Behavior of embed_stories_flow:

Selects stories LEFT JOIN vector_keys USING (idempotency_key) where vector_keys.idempotency_key IS NULL or vector_keys.content_hash != compute_content_hash(story). Exactly this predicate — no "embed everything on every run".

Upserts to LanceDB first, then writes vector_keys. If LanceDB upsert fails, the ledger is not written and the next run retries. This is the "at-least-once + reconcile" model — not two-phase commit.

Logs total=N selected=N embedded=N skipped=N.

Does not call reconcile_vectors_flow. Reconcile is its own flow, its own failure boundary.

Behavior of reconcile_vectors_flow:

Reads set(story_keys) from DuckDB stories, set(ledger_keys) from vector_keys, set(store_keys) from LanceDB.list_keys().

missing_in_store = ledger_keys - store_keys

orphan_in_store = store_keys - ledger_keys

drift_detected = bool(missing_in_store or orphan_in_store)

Writes one reconcile_runs row with duckdb_count = len(story_keys) and lancedb_count = len(store_keys).

Does not auto-repair. Reports. Auto-repair is a later spec (007 if we get there). Do not add it.

Logs drift=N missing=N orphan=N.

Both flows accept db_path and lancedb_path for test isolation. Both are wired into __main__.py as embed and reconcile subcommands.

Do not consolidate embed and reconcile into one flow. Different failure modes, different blast radii, different logs.

4. Fixtures
tests/fixtures/embed/stories.json
Ten hand-crafted Story dicts, committed to the repo, used by all three test files. Mix:

6 stories with summary set, 4 without (tests story_to_embedding_text fallback)

3 sources represented (hacker_news, github, rss:simonwillison)

Two near-duplicates (same title, different idempotency_key) — will matter in spec 004 grouping, useful now for search tests

These are contract evidence, not real data. Hand-write them; do not scrape.

5. Tests
tests/test_embed.py (~5 cases)
embed_text returns a list of length EMBEDDING_DIM with finite floats

embed_text is deterministic: two calls on the same string return the same vector (assert == within float tolerance)

embed_texts on a list returns the same vectors as sequential embed_text calls (within tolerance)

story_to_embedding_text on a story with summary includes both title and summary; on a story without summary returns title only

Model loads once: call embed_text twice, assert the module-level cache object is the same instance (use id())

Mock the model in every test except one optional slow test marked @pytest.mark.slow. The default pytest run must not download the model.

tests/test_vector_store.py (~6 cases)
upsert of 3 records → count() == 3, list_keys() contains all 3

upsert of the same 3 records again → count() == 3 (idempotent)

upsert with a changed title for one existing key → count() == 3, search returns the new title

search returns hits sorted by descending score; a query equal to a stored vector returns that key as hit #1 with score ≈ 1.0

delete of 2 keys → count() == 1, list_keys() contains only the remaining key

search(k=2) returns at most 2 hits even when 10 are stored

tests/test_reconcile.py (~4 cases)
Clean database (stories == vector_keys == store_keys) → drift_detected is False, missing_in_store == [], orphan_in_store == []

Delete one key directly from LanceDB via store.delete (leaving the ledger intact) → missing_in_store contains that key, drift_detected is True

Add one orphan key directly to LanceDB (not in vector_keys) → orphan_in_store contains that key, drift_detected is True

A reconcile_runs row is written on every reconcile call, with correct duckdb_count and lancedb_count

Existing tests
Should still pass unchanged. The only schema change is two new tables — init_db must be additive and idempotent.

6. Definition of Done
□ uv sync --extra dev installs lancedb and sentence-transformers from lockfile
□ uv run pytest → all green (≈40 tests total; spec 002's ~25 + ~15 new)
□ uv run ruff check src tests → clean
□ uv run ruff format --check src tests → clean
□ uv run mypy src → clean
□ uv run python -m clarion.flows embed runs twice on a database with 3 ingested sources:
first run reports embedded>0

second run reports embedded=0, skipped=N

□ uv run python -m clarion.flows reconcile reports drift=0 after a clean embed run
□ SELECT COUNT(*) FROM stories == SELECT COUNT(*) FROM vector_keys after a clean embed run
□ VectorStore(...).count() == SELECT COUNT(*) FROM stories after a clean embed run
□ CI passes on the PR; the default test run does not download the model
7. Anti-Goals
Do not:

Add openai, anthropic, cohere, or any remote embedding client — local only, forever for this spec

Add numpy or pyarrow as direct dependencies — they arrive transitively via sentence-transformers and lancedb, do not pin them yourself

Implement grouping, clustering, similarity thresholds, or cross-source dedup — spec 004

Implement LLM enrichment, ranking, digest, search API, or any HTTP surface

Auto-repair drift in reconcile_vectors_flow — report only

Two-phase commit, transactional outbox, or an embed queue — the ledger + reconcile model is the design

Re-embed on every run — content_hash is the gate

Embed raw payloads or urls — title + summary only

Add a Story.embedding field — vectors live in LanceDB, not DuckDB

Change Story, upsert_stories, or canonicalize_url

Consolidate embed and reconcile flows into one

Load the model in test fixtures by default — pytest must be green without a network round-trip

Do:

Read flows.py from spec 002 before writing embed_stories_flow

Use merge_insert for LanceDB upserts, never append

Write to LanceDB before writing vector_keys — that ordering is the failure model

Log total / selected / embedded / skipped in embed_stories_flow, drift / missing / orphan in reconcile_vectors_flow

Pin EMBEDDING_MODEL_REVISION in config so a silent upstream model change cannot shift vectors

Run the DoD checklist yourself before declaring complete

8. Notes for the Agent
§7 is a hard gate. If an instruction in §3 seems to require violating §7, stop and ask.

Read flows.py and collectors/hacker_news.py from spec 002 first. Every pattern you need (per-unit isolation, logging, db_path override for tests) is there.

The ledger is the whole point of this spec. If you find yourself reaching for a transaction across DuckDB and LanceDB, stop — LanceDB has no such thing, and the reconcile flow is how we handle that reality. At-least-once + reconcile is the design.

If you find a vector-dimension or model-swap story sneaking into your implementation, stop and ask. Swapping the model is a future spec with a migration story; this spec pins it.

One-line docstrings on public functions, explaining why, not what.

Prefer explicit over clever. Same rule as specs 001 and 002.