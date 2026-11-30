# Spec 002: Multi-Source Collectors

Add GitHub Releases and RSS/Atom collectors alongside the existing Hacker News collector. All three feed the same `Story` domain model and the same DuckDB table. Each source is independently scheduled and independently resilient.

- **Package:** `clarion`
- **Type:** feature extension
- **Depends on:** spec 001 (bootstrap) merged
- **Review budget:** 2 new source files, 2 new test files, 5 fixtures, 3 config functions, 2 flows

---

## 1. Scope

**In:**
- `collectors/github.py` — GitHub Releases → `Story`
- `collectors/rss.py` — RSS/Atom feeds → `Story`
- Config functions for both
- Two new flows
- Tests + fixtures for both
- One new dependency: `feedparser`

**Not in:** embeddings, grouping, LLM, digest, ranking, search, health check, backfill, MotherDuck, Prefect Cloud, deploy workflow.

**Definition of done:** all three sources (`hacker_news`, `github`, `rss`) can be ingested independently into the same DuckDB table; running any collector twice reports `inserted=0` on the second run; a duplicate article across sources is findable via `canonical_url`.

---

## 2. Files

| File | Change |
|---|---|
| `src/clarion/collectors/__init__.py` | new (empty) |
| `src/clarion/collectors/github.py` | new |
| `src/clarion/collectors/rss.py` | new |
| `src/clarion/config.py` | +3 functions |
| `src/clarion/flows.py` | +2 flows |
| `pyproject.toml` | +`feedparser>=6.0` |
| `tests/test_github_adapter.py` | new |
| `tests/test_rss_adapter.py` | new |
| `tests/fixtures/github/*.json` | 3 files |
| `tests/fixtures/rss/*.xml` | 2 files |

**Before starting:** move the existing `src/clarion/hacker_news.py` → `src/clarion/collectors/hacker_news.py`. Update imports in `flows.py` and `tests/`. This makes the layout symmetric — one file per source, one package.

---

## 3. Contracts

### 3.1 GitHub collector — `collectors/github.py`

Same three-layer structure as HN. **Do not invent a new pattern.**

```python
class RawGitHubRelease(TypedDict):
    id: NotRequired[int]
    tag_name: NotRequired[str]
    name: NotRequired[str]
    body: NotRequired[str]
    html_url: NotRequired[str]
    published_at: NotRequired[str]        # ISO8601
    created_at: NotRequired[str]
    draft: NotRequired[bool]
    prerelease: NotRequired[bool]
    author: NotRequired[dict]

def github_release_to_story(
    release: RawGitHubRelease, repo: str
) -> Story | None: ...

@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_github_releases(repos: list[str] | None = None) -> list[Story]: ...
```

Adapter rules:
- `external_id = f"{repo}@{tag_name}"` — namespace by repo; one release per tag per repo is enforced by GitHub
- Drop `draft=True` (not public)
- Keep `prerelease=True` — flag it in `metadata["prerelease"]`, don't drop it
- If `name` empty, fall back to `tag_name`
- `metadata` holds `repo`, `tag`, `prerelease`, `author`
- `summary = body[:500]` or `None` (LLM will replace this in spec 004)
- This requires adding `summary: str | None = None` to `Story` and persisting it in `upsert_stories`.
- Drop if `tag_name` or `html_url` missing

`collect_github_releases` behavior:
- Per-repo `try/except` — one 404 repo never aborts the batch
- Logs `repos=N failed=N kept=N dropped=N`
- Uses `GITHUB_TOKEN` if set (unauthenticated gets 60 req/hr)

API: `GET https://api.github.com/repos/{repo}/releases?per_page=10`

### 3.2 RSS collector — `collectors/rss.py`

`feedparser` normalizes RSS 2.0 and Atom 2.0 into one entry shape — that library *is* the format adapter. We only adapt the fields.

```python
def rss_entry_to_story(entry: Any, feed_url: str) -> Story | None: ...

@task(retries=3, retry_delay_seconds=exponential_backoff(backoff_factor=2))
def collect_rss_feeds(feed_urls: list[str] | None = None) -> list[Story]: ...
```

Adapter rules:
- `external_id = f"{feed_url}::{entry.id or entry.link}"` — **namespaced by feed**, because the same Atom `<id>` can appear in two feeds
- Drop if `title` or `link` missing
- `published_at`: prefer `published_parsed` (real date) over `updated_parsed` (changes on edit); fall back to `now_utc` if neither
- `metadata` holds `feed_url`, `author`
- **Do not** attempt cross-feed dedup here — that's `canonical_url`'s job downstream

`collect_rss_feeds` behavior:
- Per-feed `try/except` — one broken feed never aborts the batch
- Use `httpx.get()` to fetch bytes, then `feedparser.parse(bytes)` — do not use `feedparser`'s own URL fetching (less control over timeouts/redirects)
- Raise only if `parsed.bozo and not parsed.entries` (feed is genuinely broken)
- Logs `feeds=N failed=N kept=N dropped=N`

### 3.3 Config additions

```python
def get_github_repos() -> list[str]: ...
    # env GITHUB_REPOS, comma-separated
    # default: "pandas-dev/pandas,python/cpython"

def get_github_token() -> str | None: ...
    # env GITHUB_TOKEN, or None

def get_rss_feeds() -> list[str]: ...
    # env RSS_FEEDS, comma-separated
    # default: "https://simonwillison.net/atom/everything/,"
    #          "https://blog.python.org/feeds/posts/default"
```

Read env at call time, not import time.

### 3.4 Two new flows in `flows.py`

Identical pattern to `ingest_hacker_news_flow`:

```python
def _run_github_ingest(
    repos: list[str], collector: Callable[[list[str]], list[Story]],
    db_path: str | None = None,
) -> dict[str, int]:
    stories = collector(repos)
    with get_connection(db_path) as conn:
        return upsert_stories(conn, stories)

@flow(name="ingest-github-releases")
def ingest_github_flow(repos: list[str] | None = None) -> dict[str, int]: ...

def _run_rss_ingest(...) -> dict[str, int]: ...

@flow(name="ingest-rss")
def ingest_rss_flow(feed_urls: list[str] | None = None) -> dict[str, int]: ...
```

Both get `if __name__ == "__main__"` entrypoints so they can be run as `python -m clarion.flows` (add a `__main__.py` with a CLI dispatcher, or accept `sys.argv` — your call, but keep it minimal).

**Do not** consolidate the three flows into one "multi-source" flow yet. Three independent flows = three independent failure boundaries = the fault-isolation property from the sprint plan. Consolidation can happen in spec 007 if Prefect Cloud's 5-deployment limit forces it.

---

## 4. Fixtures

### `tests/fixtures/github/`

Three files:

- **`release_standard.json`** — normal release: `tag_name="v2.1.0"`, non-empty `name`, `body` with markdown, `published_at` with `Z` suffix, `draft=false`, `prerelease=false`
- **`release_prerelease.json`** — `prerelease=true`, should be **kept** (not dropped)
- **`release_draft.json`** — `draft=true`, `published_at=null`, should be **dropped**

### `tests/fixtures/rss/`

Two files:

- **`atom_sample.xml`** — one Atom feed with **two** entries: one with `<published>`, one with only `<updated>` (tests the fallback)
- **`rss2_sample.xml`** — one RSS 2.0 feed with one `<item>`, using `<guid>` and `<pubDate>`

Capture these from real feeds once, trim to essentials, commit them. They are contract evidence.

---

## 5. Tests

### `tests/test_github_adapter.py` (~6 cases)

- Standard release → correct `Story` fields, correct `idempotency_key`
- Prerelease → kept, `metadata["prerelease"] is True`
- Draft → returns `None`
- Empty `name` → title falls back to `tag_name`
- Missing `tag_name` → returns `None`
- Missing `html_url` → returns `None`

### `tests/test_rss_adapter.py` (~5 cases)

- Atom entry with `published` → uses `published_at`
- Atom entry without `published` → uses `updated`
- RSS 2.0 entry → correct `Story`, namespaced `external_id`
- Same `<guid>` in two different feeds → **different** `idempotency_key`, **same** `canonical_url` (this is the key cross-source dedup assertion)
- Entry with no `<link>` → returns `None`

### Existing tests

Should still pass unchanged after the `collectors/` package move. If they don't, the move was done wrong — fix the move, don't touch the tests.

---

## 6. Definition of Done

- [ ] `uv sync --extra dev` installs `feedparser` from lockfile
- [ ] `uv run pytest` → all green (≈25 tests total; bootstrap's ~14 + ~11 new)
- [ ] `uv run ruff check src tests` → clean
- [ ] `uv run ruff format --check src tests` → clean
- [ ] `uv run mypy src` → clean
- [ ] `uv run python -m clarion.flows ingest_github` runs twice; second run reports `inserted=0`
- [ ] `uv run python -m clarion.flows ingest_rss` runs twice; second run reports `inserted=0`
- [ ] `SELECT source, COUNT(*) FROM stories GROUP BY 1` shows three rows
- [ ] `SELECT canonical_url, COUNT(*) FROM stories GROUP BY 1 HAVING COUNT(*) > 1` returns results if any article appears in more than one source (the cross-source dedup join key works)
- [ ] CI passes on the PR

---

## 7. Anti-Goals

**Do not:**
- Add `lancedb`, `sentence-transformers`, `pyarrow`, `numpy`, or `openai` — spec 003/004
- Implement embeddings, grouping, enrichment, ranking, digest, search
- Add `GroupedStory`, `FeedSource`, or any new domain model — one `Story` covers all three sources
- Add a `sources` config table — env vars are enough until spec 007
- Consolidate the three flows into one — separate failure boundaries are the point
- Add `deploy.yaml` — spec 007
- Add `test_durability` style integration tests against live APIs — fixtures only
- Change `upsert_stories`, `canonicalize_url`, or `Story`, except for the approved optional `Story.summary` field and its persistence in `upsert_stories`
- Invent a new collector pattern — read `collectors/hacker_news.py` first, then mirror it

**Do:**
- Move `hacker_news.py` into `collectors/` first, verify tests still pass, then start the new sources
- Capture fixtures from live APIs once, trim, commit
- Log `fetched/kept/dropped` in every collector
- Run the DoD checklist yourself before declaring complete

---

## 8. Notes for the Agent

- **§7 is a hard gate.** If an instruction in §3 seems to require violating §7, stop and ask.
- **Read `collectors/hacker_news.py` first.** Every pattern you need (raw model, adapter, task structure, isolation, logging) is there. Do not deviate.
- **If a new source reveals a genuine gap in `Story`, stop and ask** — do not extend the model silently. The whole point of the domain contract is stability across sources.
- **One-line docstrings on public functions**, explaining why, not what.
- **Prefer explicit over clever.** Same rule as spec 001.