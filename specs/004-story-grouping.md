# Spec 004: Story Grouping (Near-Duplicate Clustering)

Cluster stories that are semantically similar into groups, so the digest can present one item per event instead of N near-duplicates. This is a pure algorithm: no external calls, no LLM, and no new dependencies. Output is deterministic for a given input.

| Metadata | Value |
| --- | --- |
| Package | `clarion` |
| Type | Feature extension |
| Depends on | Spec 003 (embeddings + LanceDB) merged |
| Review budget | 2 new source files, 2 new test files, 1 fixture file, 1 config function, 1 flow, 2 schema tables |

> **Cross-reference note:** Spec 002 said “LLM will replace this in spec 004,” and spec 003 deferred “grouping” to spec 004. This spec resolves the split: grouping is 004, and LLM enrichment is 005. The `summary` field stays as the raw excerpt after 004; it is replaced in 005, not here.

## 1. Scope

### In scope

- `grouping/cluster.py` — union-find over the similarity graph
- `grouping/group.py` — `StoryGroup` construction
- `story_groups` and `story_group_members` tables in DuckDB
- `group_stories_flow` — batch recompute of all groups
- Config: `GROUP_SIM_THRESHOLD` (default `0.82`)
- Tests and one fixture file

### Out of scope

LLM enrichment (spec 005), ranking, digest, search, incremental grouping, group stability across input changes, and ANN indexing.

### Definition of done

After `group_stories_flow` runs on a database with N stories that all have vectors:

- `story_group_members` covers every vector-backed story exactly once.
- Near-duplicates from different sources land in the same group.
- `group_id` is stable across reruns with the same input.
- Running the flow twice reports the same groups.

Stories without vectors are skipped and logged, as described in §3.5.

## 2. Files

| File | Change |
| --- | --- |
| `src/clarion/grouping/__init__.py` | New (empty) |
| `src/clarion/grouping/cluster.py` | New |
| `src/clarion/grouping/group.py` | New |
| `src/clarion/config.py` | +1 function |
| `src/clarion/db/schema.sql` | +`story_groups`, +`story_group_members` |
| `src/clarion/flows.py` | +1 flow |
| `src/clarion/__main__.py` | +1 subcommand |
| `tests/test_cluster.py` | New |
| `tests/test_group.py` | New |
| `tests/fixtures/grouping/stories_with_vectors.json` | New |

Before starting, read `vectors/store.py` and `flows.py` from spec 003. The flow pattern (`db_path`/`lancedb_path` overrides, per-unit isolation, logging) is there. Do not invent a new pattern.

## 3. Contracts

### 3.1 Clustering — `grouping/cluster.py`

Pure algorithm. No I/O, database, or LanceDB. Takes a dict of key → vector and returns clusters.

```python
def cluster_by_similarity(
    items: dict[str, list[float]],
    threshold: float = 0.82,
) -> list[list[str]]:
    """Return clusters of keys. Each cluster has >=1 key.
    Two keys are in the same cluster if there's a path of pairs
    each of which has cosine similarity >= threshold.
    Clusters are sorted by (size desc, first_key asc)."""
    ...

def cosine_similarity(a: list[float], b: list[float]) -> float: ...
```

Rules:

- Implement union-find (disjoint set) directly. Do not use sklearn, scipy, networkx, or numpy as a direct dependency.
- Cosine similarity: `dot(a, b) / (norm(a) * norm(b))`. A zero-norm edge case returns `0.0`.
- No timeout or retry — pure function. Raise `ValueError` with a clear message on empty input or mismatched vector dimensions.
- Deterministic: same input → same output (including cluster ordering). Test this.
- O(N²) pairwise comparison is fine at current scale. See §5 scale note.

### 3.2 Group construction — `grouping/group.py`

Turns a cluster into a `StoryGroup` and persists it.

```python
class StoryGroup(BaseModel):
    group_id: str
    member_keys: list[str]  # sorted, stable
    headline: str | None  # None until spec 005
    summary: str | None  # None until spec 005
    why_it_matters: str | None  # None until spec 005
    sources: list[str]  # distinct sources across members
    uncertainty_flag: bool  # False until spec 005
    enrichment_status: Literal["pending", "ok", "failed"] = "pending"

def compute_group_id(member_keys: list[str]) -> str:
    """sha256 of sorted, comma-joined member keys. Stable across reruns."""
    ...

def build_group(cluster: list[str], stories_by_key: dict[str, Story]) -> StoryGroup:
    """Assemble a StoryGroup from a cluster. Raises KeyError if any key
    is missing from stories_by_key."""
    ...
```

Rules:

- `group_id = sha256(",".join(sorted(member_keys)))` — stable across reruns; changes only when membership changes.
- `sources = sorted(set(story.source for story in members))` — deduplicated and sorted.
- `headline`, `summary`, and `why_it_matters` are `None`; `enrichment_status` is `"pending"`; `uncertainty_flag` is `False`. Spec 005 fills these.
- Do not call any external service. Do not import from `llm/` (it does not exist yet).

### 3.3 DuckDB schema additions

```sql
CREATE TABLE IF NOT EXISTS story_groups (
    group_id          VARCHAR PRIMARY KEY,
    headline          VARCHAR,
    summary           VARCHAR,
    why_it_matters    VARCHAR,
    sources           JSON NOT NULL,
    uncertainty_flag  BOOLEAN NOT NULL DEFAULT FALSE,
    enrichment_status VARCHAR NOT NULL DEFAULT 'pending',
    created_at        TIMESTAMP NOT NULL,
    updated_at        TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS story_group_members (
    group_id        VARCHAR NOT NULL,
    idempotency_key VARCHAR NOT NULL,
    PRIMARY KEY (group_id, idempotency_key)
);
```

Both tables are created by `init_db()` (spec 001) and must be idempotent (no-ops on rerun).

### 3.4 Config addition

```python
def get_group_sim_threshold() -> float: ...
```

- Environment variable: `GROUP_SIM_THRESHOLD`, default `0.82`.
- Read at call time, not import time.

### 3.5 One new flow in `flows.py`

```python
def _run_group(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Batch recompute: reads all stories, their vectors from LanceDB,
    clusters, builds groups, replaces all rows in story_groups +
    story_group_members. Returns groups/singletons/with_vector counts."""
    ...

@flow(name="group-stories")
def group_stories_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]: ...
```

Behavior:

- Batch recompute from scratch on every run. Delete all rows from `story_group_members`, then `story_groups`, then re-insert from the fresh clustering. Explicit and stateless.
- Read stories from DuckDB and vectors from LanceDB. If a story has no vector, skip it and log a warning — do not crash. Reconciliation is spec 003's concern, not 004's.
- Singleton clusters (size 1) still form a `StoryGroup` — every story appears in exactly one group. This ensures the digest (spec 006) can iterate `story_groups` and cover all stories without a union query.
- For the same input set, `group_id` is identical across reruns. If the input changes (new or deleted story), `group_id` may change for affected groups — that is expected. See §7.
- Log `stories=N with_vector=N groups=N singletons=N`.
- Both flow signatures accept `db_path` and `lancedb_path` for test isolation, and are wired into `__main__.py` as a `group` subcommand.
- Do not consolidate into the ingest or embed flows. Grouping is its own flow with its own schedule and failure boundary.

## 4. Fixtures

### `tests/fixtures/grouping/stories_with_vectors.json`

Ten Story dicts (the same ten from spec 003's fixture) plus a parallel `vectors` dict keyed by `idempotency_key`. Hand-crafted 384-dimensional vectors are impractical; generate real vectors once with the pinned model and commit them.

File shape:

```jsonc
{
  "_meta": "Generated with sentence-transformers/all-MiniLM-L6-v2, revision <sha>. Do not regenerate unless the model changes.",
  "stories": [/* 10 Story dicts */],
  "vectors": { "<idempotency_key>": [384 floats], ... }
}
```

Include at least one cross-source near-duplicate pair (for example, the same article appearing in HN and in an RSS feed with slightly different titles) so the “same group from different sources” DoD item has real evidence.

## 5. Tests

### `tests/test_cluster.py` (~7 cases)

- Empty input → raises `ValueError`
- One item → one cluster of size 1
- Two identical vectors → one cluster of size 2 (similarity 1.0 ≥ threshold)
- Two orthogonal vectors → two clusters of size 1
- Three-item transitive chain: A~B, B~C, A!~C → one cluster of size 3 (union-find transitive)
- Threshold boundary: similarity == threshold → same cluster; similarity == threshold − epsilon → different clusters
- Every clustering test with non-empty input asserts an exact, disjoint partition of the input keys: each key appears once, with no missing, duplicate, or unknown keys and no empty clusters.
- A regression test passes deliberately malformed memberships (missing, duplicated, and unknown keys) to the partition assertion helper and verifies that it fails.

> **Scale note:** With N=10 fixture items, pairwise comparison means 45 comparisons — instant. Do not add scale tests here. If a future spec needs scale benchmarks, put them in a dedicated benchmark file.

### `tests/test_group.py` (~5 cases)

- `compute_group_id` is deterministic: same keys → same ID, regardless of input order
- `compute_group_id` differs for different key sets
- `build_group` on a 2-member cluster → sources deduplicated and sorted, `enrichment_status == "pending"`, `headline is None`
- `build_group` on a singleton → group has 1 member, 1 source
- `build_group` raises `KeyError` if a member is missing from `stories_by_key`

### Integration: `group_stories_flow` (~4 cases)

- Run on clean fixture → `story_group_members` has one row per story, `story_groups` has one row per cluster
- Run twice → same `group_ids`, same membership (idempotent)
- Add a duplicate story, run again → group grows by 1, `group_id` changes (expected, see §7)
- Story with no vector → skipped, logged, other stories still grouped

### Existing tests

Should still pass. The schema change is additive; `init_db` must remain idempotent.

## 6. Definition of Done

- [ ] `uv run pytest` → all green (≈56 tests total; spec 003's ~40 + ~16 new)
- [ ] `uv run ruff check src tests` → clean
- [ ] `uv run ruff format --check src tests` → clean
- [ ] `uv run mypy src` → clean
- [ ] `uv run python -m clarion.flows group` runs on a fully embedded database with 3 ingested sources, and the following checks each return zero:

  ```sql
  -- Stories with no vector are excluded from this fully embedded run.
  SELECT COUNT(*) AS missing_stories
  FROM stories s
  WHERE NOT EXISTS (
      SELECT 1
      FROM story_group_members m
      WHERE m.idempotency_key = s.idempotency_key
  );

  SELECT COUNT(*) AS unknown_members
  FROM story_group_members m
  WHERE NOT EXISTS (
      SELECT 1
      FROM stories s
      WHERE s.idempotency_key = m.idempotency_key
  );

  SELECT COUNT(*) AS duplicate_memberships
  FROM (
      SELECT idempotency_key
      FROM story_group_members
      GROUP BY idempotency_key
      HAVING COUNT(*) <> 1
  ) duplicates;
  ```

- [ ] Running `group` a second time produces identical `group_ids` and membership
- [ ] A fixture where two stories from different sources have near-duplicate titles lands in the same group
- [ ] CI passes on the PR

## 7. Anti-Goals

### Do not

- Call any LLM, embedding API, or external service.
- Add sklearn, scipy, networkx, or numpy as a direct dependency.
- Implement incremental grouping, group stability across input changes, or group merging.
- Implement LLM enrichment (`headline`, `summary`, and `why_it_matters` stay `None`).
- Implement ranking, digest, or search.
- Persist groups across runs — batch recompute from scratch is the design.
- Auto-add missing vectors to LanceDB — if a story has no vector, skip it and log; reconciliation is spec 003's job.
- Change `Story`, `upsert_stories`, `VectorStore`, or the embed/reconcile flows.
- Consolidate group with embed — different failure modes, different schedules.
- Add `group_id` history or versioning — not needed yet.
- Add an `enriched_at` column — spec 005.
- Retry or fall back on similarity computation failures — pure function, raise on bad input.

### Do

- Read `flows.py` from spec 003 before writing `group_stories_flow`.
- Implement union-find in `cluster.py` — clean, ~30 lines, testable.
- Use batch recompute (delete + insert) for grouping.
- Make `group_id` deterministic: `sha256(",".join(sorted(member_keys)))`.
- Keep singleton stories as 1-member groups so every story appears in exactly one group.
- Log stories / with_vector / groups / singletons.
- Run the DoD checklist before declaring complete.

## 8. Notes for the Agent

§7 is a hard gate. If an instruction in §3 seems to require violating §7, stop and ask.

Batch recompute is the design. Do not build incremental grouping. Do not maintain a “last grouped” watermark. Delete and re-insert on every run.

`group_id` changes when membership changes. This is expected. Downstream consumers (digest, spec 006) read groups freshly each run and do not persist `group_id` references across time. If stability is needed later, that is a future spec.

Union-find is ~30 lines. Do not reach for a graph library. Do not import numpy.

If you find yourself adding an `enrichment_status` update path, stop. That is spec 005. Groups are created with `enrichment_status="pending"` and stay that way until 005 runs.

One-line docstrings on public functions, explaining why, not what.

Prefer explicit over clever. Same rule as specs 001–003.