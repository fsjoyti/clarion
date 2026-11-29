# Bootstrap Spec: `clarion`

A developer-news digest. This bootstrap ships the walking skeleton: Hacker News → DuckDB, scheduled with Prefect, idempotent by construction, tested, with CI.

- **Package:** `clarion`
- **Type:** bootstrap (walking skeleton)
- **Review budget:** ~6 source files, ~3 test files, 1 CI workflow

---

## 1. Scope

**In (this bootstrap):**
- Hacker News collector → `Story` objects
- DuckDB storage with idempotent upsert + append-only migrations
- One Prefect flow, end-to-end
- Tests + CI using `uv`

**Not in:** GitHub/RSS collectors, embeddings, grouping, LLM, ranking, digest, MotherDuck, Prefect Cloud, UI.

**Definition of "done":** running `uv run python -m clarion.flows.ingest_hacker_news` twice against live HN leaves the same row count both times, and `uv run pytest` passes.

---

## 2. Files to Create

| File | What it does |
|---|---|
| `pyproject.toml` | Project metadata, deps, ruff + mypy + pytest config |
| `src/clarion/__init__.py` | `__version__ = "0.1.0"` |
| `src/clarion/config.py` | 3 env-reading functions (see §3.4) |
| `src/clarion/models.py` | `Story` model (see §3.1) |
| `src/clarion/urls.py` | `canonicalize_url` (see §3.2) |
| `src/clarion/hacker_news.py` | raw model, adapter, collector task (see §3.3) |
| `src/clarion/storage.py` | DuckDB connection, migrations, upsert (see §3.5) |
| `src/clarion/flows.py` | `_run_ingest` + `ingest_hacker_news_flow` |
| `tests/test_urls.py` | ~6 parametrized cases |
| `tests/test_adapter.py` | ~5 cases (one per fixture + defensive) |
| `tests/test_upsert.py` | ~5 cases (idempotency is the key one) |
| `tests/fixtures/hn/*.json` | 3 fixtures: `story_link`, `story_text_post`, `comment` |
| `tests/conftest.py` | `load_fixture` pytest fixture |
| `.github/workflows/ci.yaml` | uv setup → lint → type → test |
| `README.md` | setup + "how is this idempotent?" answer |
| `.gitignore` | `data/`, `*.duckdb`, `.venv/`, `__pycache__/` |

Everything else that was in the full spec (llm/, enrichment/, deploy.yaml, stub modules, extra models) is **deferred to future specs**. Do not create it.

---

## 3. Contracts

### 3.1 `Story` — the domain contract

```python
class Story(BaseModel):
    model_config = ConfigDict(frozen=True)

    source: str                # 'hacker_news'
    external_id: str
    title: str
    url: str                   # original
    canonical_url: str         # normalized (from canonicalize_url)
    published_at: datetime     # tz-aware UTC
    fetched_at: datetime       # default_factory=now_utc
    metadata: dict[str, Any] = {}   # source-specific extras only

    @computed_field
    @property
    def idempotency_key(self) -> str:
        return f"{self.source}:{self.external_id}"
```

Rules:
- `frozen=True` — value object, no mutation
- Only `metadata` holds source-specific fields
- `idempotency_key` is derived, never stored as a field

### 3.2 `canonicalize_url` — the dedup key

```python
def canonicalize_url(url: str) -> str: ...
```

- Lowercase scheme + host
- Strip tracking params: `utm_*`, `fbclid`, `gclid`, `ref`, `ref_src`
- Drop fragment
- Strip trailing slash (except root `/`)
- Sort remaining query params

### 3.3 HN adapter + collector

Three pieces, in one file:

```python
class RawHNItem(TypedDict):
    id: int
    type: NotRequired[str]       # 'story' | 'comment' | 'job' | 'poll'
    title: NotRequired[str]
    url: NotRequired[str]
    time: NotRequired[int]       # unix epoch
    score: NotRequired[int]
    deleted: NotRequired[bool]
    dead: NotRequired[bool]

def hn_item_to_story(item: RawHNItem) -> Story | None: ...

@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_hn_stories(limit: int = 50) -> list[Story]: ...
```

Adapter rules:
- Drop `type` not in `{"story", "job", "poll"}`
- Drop `deleted` or `dead`
- If `url` missing, use `https://news.ycombinator.com/item?id={id}`
- If `title` missing, use `"(untitled)"`
- `metadata` holds `score` and `hn_type`

`collect_hn_stories` logs `fetched=N kept=N dropped=N` and never raises on a per-item failure.

HN API: `https://hacker-news.firebaseio.com/v0/newstories.json` for ids, then `/item/{id}.json` per item.

### 3.4 `config.py` — three functions

```python
def get_db_path() -> str: ...     # env CLARION_DB, default "./data/clarion.duckdb"
def get_hn_limit() -> int: ...    # env HN_LIMIT, default 50
def get_hn_base() -> str: ...     # default "https://hacker-news.firebaseio.com/v0"
```

Read env at **call time**, not import time.

### 3.5 Storage — the idempotency contract

```python
@contextmanager
def get_connection(db_path: str | None = None) -> Iterator[duckdb.DuckDBPyConnection]: ...
    # applies migrations on open; ':memory:' supported for tests

def upsert_stories(conn, stories: list[Story]) -> dict[str, int]: ...
    # returns {"received": int, "inserted": int, "updated": int}
    # INSERT ... ON CONFLICT (idempotency_key) DO UPDATE
    # updates: title, url, canonical_url, summary, metadata, fetched_at
    # never updates: source, external_id, published_at (identity)

def count_stories(conn, source: str | None = None) -> int: ...
```

**Migration v1** — append-only list, tracked in `schema_migrations`:

```sql
CREATE TABLE IF NOT EXISTS stories (
    idempotency_key  VARCHAR PRIMARY KEY,
    source           VARCHAR NOT NULL,
    external_id      VARCHAR NOT NULL,
    title            VARCHAR NOT NULL,
    url              VARCHAR NOT NULL,
    canonical_url    VARCHAR NOT NULL,
    published_at     TIMESTAMPTZ NOT NULL,
    fetched_at       TIMESTAMPTZ NOT NULL,
    summary          VARCHAR,
    metadata         JSON,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, external_id)
);
CREATE INDEX IF NOT EXISTS idx_stories_canonical_url ON stories (canonical_url);
```

### 3.6 Flow — the testable split

```python
def _run_ingest(
    limit: int,
    collector: Callable[[int], list[Story]],
    db_path: str | None = None,
) -> dict[str, int]:
    stories = collector(limit)
    with get_connection(db_path) as conn:
        return upsert_stories(conn, stories)

@flow(name="ingest-hacker-news")
def ingest_hacker_news_flow(limit: int = 50) -> dict[str, int]:
    return _run_ingest(limit, collect_hn_stories)

if __name__ == "__main__":
    ingest_hacker_news_flow()
```

Business logic in `_run_ingest` (testable without Prefect). Flow is a thin shell.

---

## 4. `pyproject.toml` — minimal deps only

```toml
[project]
name = "clarion"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "prefect>=3.0",
    "duckdb>=1.0",
    "pandas>=2.0",
    "pydantic>=2.0",
    "httpx>=0.27",
]

[project.optional-dependencies]
dev = [
    "pytest>=8.0",
    "ruff>=0.5",
    "mypy>=1.10",
]

[tool.ruff]
line-length = 100
target-version = "py312"

[tool.ruff.lint]
select = ["E", "F", "I", "N", "UP", "B", "SIM", "RUF"]

[tool.mypy]
python_version = "3.12"
strict = true
warn_unreachable = true
```

**Do not add** `lancedb`, `sentence-transformers`, `pyarrow`, `feedparser` — they aren't used by this bootstrap. They belong in the future spec that uses them.

---

## 5. CI — one workflow

`.github/workflows/ci.yaml`:

```yaml
name: CI
on:
  pull_request:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v7
        with:
          version: "0.10.8"
          enable-cache: true
          cache-dependency-glob: "uv.lock"
      - run: uv python install
      - run: uv sync --locked --extra dev
      - run: uv run ruff check src tests
      - run: uv run ruff format --check src tests
      - run: uv run mypy src
      - run: uv run pytest tests/ -v
        env:
          CLARION_DB: ":memory:"
```

The `--locked --extra dev` flags are non-negotiable: `--locked` fails if `uv.lock` is stale, `--extra dev` installs the `[dev]` group (plain `uv sync` does not).

---

## 6. Definition of Done

- [ ] `uv lock` produces `uv.lock`, committed
- [ ] `uv run pytest` → all green (≥14 tests)
- [ ] `uv run ruff check src tests` → clean
- [ ] `uv run mypy src` → clean
- [ ] `uv run python -m clarion.flows.ingest_hacker_news` runs twice; second run reports `inserted=0`, `updated=N`
- [ ] CI passes on the initial PR
- [ ] README answers: *"Re-running any collector is safe by construction — the upsert is keyed on `(source, external_id)`, so no batch, however many times replayed, can grow the table."*

---

## 7. Anti-Goals

**Do not:**
- Add GitHub or RSS collectors
- Create `llm/`, `enrichment/`, or any stub module
- Add `GroupedStory`, `FeedSource`, or any model not listed in §3.1
- Implement embeddings, grouping, enrichment, ranking, or digest
- Add `deploy.yaml` (Prefect Cloud is a future spec)
- Edit a shipped migration — new schema = new entry
- Use `pip` or `requirements.txt`
- Hit live APIs in tests
- Put logic inside `@flow` / `@task` bodies

**Do:**
- Capture 3 HN fixtures once from live API, commit them
- Log `fetched/kept/dropped` in every collector
- Use `uv run` for every CI command

---

## 8. Notes for the Agent

- **§7 is a hard gate.** If an instruction in §3 seems to require violating §7, stop and ask.
- **Patterns to follow:** `_run_ingest` is the flow pattern; `hn_item_to_story` is the adapter pattern; `upsert_stories` is the storage pattern. When in doubt, mimic these.
- **One-line docstrings on public functions**, explaining *why*, not *what*.
- **Prefer explicit over clever.** No metaprogramming, no magic decorators.