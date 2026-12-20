"""Compare the DuckDB ledger against LanceDB and record drift — report only, never repair."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime

from prefect import flow

from clarion.storage import get_connection
from clarion.vectors.store import VectorStore

logger = logging.getLogger(__name__)


def _run_reconcile(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Diff ledger vs store keys and persist one reconcile_runs row per invocation.

    Auto-repair is deliberately absent: this flow's blast radius is a log line and
    an audit row, so it can run on any schedule without risking data loss.
    """
    started_at = datetime.now(UTC)
    with get_connection(db_path) as conn:
        story_keys = {
            str(row[0]) for row in conn.execute("SELECT idempotency_key FROM stories").fetchall()
        }
        ledger_keys = {
            str(row[0])
            for row in conn.execute("SELECT idempotency_key FROM vector_keys").fetchall()
        }

    store = VectorStore(lancedb_path)
    store_keys = store.list_keys()

    missing_in_store = sorted(ledger_keys - store_keys)
    orphan_in_store = sorted(store_keys - ledger_keys)
    drift_detected = bool(missing_in_store or orphan_in_store)

    finished_at = datetime.now(UTC)
    run_id = uuid.uuid4().hex
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT INTO reconcile_runs (
                run_id, started_at, finished_at, duckdb_count, lancedb_count,
                drift_detected, missing_in_store, orphan_in_store
            ) VALUES (?, ?, ?, ?, ?, ?, ?::JSON, ?::JSON)
            """,
            [
                run_id,
                started_at.replace(tzinfo=None),
                finished_at.replace(tzinfo=None),
                len(story_keys),
                len(store_keys),
                drift_detected,
                json.dumps(missing_in_store),
                json.dumps(orphan_in_store),
            ],
        )

    logger.info(
        "drift=%d missing=%d orphan=%d",
        int(drift_detected),
        len(missing_in_store),
        len(orphan_in_store),
    )
    return {
        "drift": int(drift_detected),
        "missing": len(missing_in_store),
        "orphan": len(orphan_in_store),
        "duckdb_count": len(story_keys),
        "lancedb_count": len(store_keys),
    }


@flow(name="reconcile-vectors")
def reconcile_vectors_flow(
    db_path: str | None = None,
    lancedb_path: str | None = None,
) -> dict[str, int]:
    """Prefect shell kept separate from embed: different failure modes, different logs."""
    return _run_reconcile(db_path=db_path, lancedb_path=lancedb_path)


if __name__ == "__main__":
    print(reconcile_vectors_flow())
