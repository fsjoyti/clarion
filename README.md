# Clarion

A developer-news digest. This bootstrap is the walking skeleton: Hacker News → DuckDB, scheduled with Prefect, idempotent by construction.

## Setup

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --extra dev
```

## Ingest Hacker News

```bash
uv run python -m clarion.flows.ingest_hacker_news
```

Optional environment variables (read at call time):

| Variable     | Default                                      |
|--------------|----------------------------------------------|
| `CLARION_DB` | `./data/clarion.duckdb`                      |
| `HN_LIMIT`   | `50`                                         |
| `HN_BASE`    | `https://hacker-news.firebaseio.com/v0`      |

## Tests

```bash
uv run pytest
uv run ruff check src tests
uv run mypy src
```

## How is this idempotent?

Re-running any collector is safe by construction — the upsert is keyed on `(source, external_id)`, so no batch, however many times replayed, can grow the table.
