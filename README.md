# Clarion

Clarion collects developer news from Hacker News, GitHub Releases, and RSS/Atom feeds into DuckDB. It can create local text embeddings in LanceDB, report drift between the vector store and its DuckDB ledger, and group semantically similar stories.

## Current status

Implemented flows:

- `ingest_hacker_news` — collect Hacker News stories.
- `ingest_github` — collect GitHub Releases from configured repositories.
- `ingest_rss` — collect RSS and Atom entries.
- `embed` — embed new or changed stories locally with `sentence-transformers/all-MiniLM-L6-v2` and store vectors in LanceDB.
- `reconcile` — compare the DuckDB vector ledger with LanceDB and record drift; this flow reports drift but does not repair it.
- `group` — cluster vector-backed stories into deterministic near-duplicate groups.

LLM enrichment, ranking, digest generation, and search are not implemented.

## Setup

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --extra dev
```

The first `embed` run may download the embedding model. Set `EMBEDDING_MODEL_REVISION` to a specific model revision when you need reproducible embeddings.

## Run a flow

Run one flow at a time:

```bash
uv run python -m clarion.flows ingest_hacker_news
uv run python -m clarion.flows ingest_github
uv run python -m clarion.flows ingest_rss
uv run python -m clarion.flows embed
uv run python -m clarion.flows reconcile
uv run python -m clarion.flows group
```

## Configuration

Environment variables are read at call time.

| Variable | Default | Description |
| --- | --- | --- |
| `CLARION_DB` | `./data/clarion.duckdb` | DuckDB database path |
| `LANCEDB_PATH` | `./data/lancedb` | LanceDB data directory |
| `HN_LIMIT` | `50` | Maximum number of Hacker News items fetched |
| `HN_BASE` | `https://hacker-news.firebaseio.com/v0` | Hacker News API base URL |
| `GITHUB_REPOS` | `pandas-dev/pandas,python/cpython` | Comma-separated repositories to check for releases |
| `GITHUB_TOKEN` | Unset | Optional token for GitHub API access |
| `RSS_FEEDS` | `https://simonwillison.net/atom/everything/,https://blog.python.org/feeds/posts/default` | Comma-separated RSS or Atom feed URLs |
| `EMBEDDING_MODEL_REVISION` | `main` | Sentence Transformers model revision |
| `GROUP_SIM_THRESHOLD` | `0.82` | Cosine-similarity cutoff for grouping stories |

## Tests and checks

```bash
uv run pytest
uv run ruff check src tests
uv run ruff format --check src tests
uv run mypy src
```

## Idempotency

Ingestion upserts stories by their `idempotency_key` (with `(source, external_id)` as a unique identity), so rerunning a collector updates existing stories instead of adding duplicate rows. Embedding also tracks a content hash and skips stories whose embedded title and summary have not changed. Reconciliation is a separate, report-only flow, so it never silently modifies either store.
