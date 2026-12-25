"""Transactional SQLite relational sink with idempotent UPSERT, checkpoints, and audit logs."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any, Iterator, Sequence

from src.validator import DLQRecord, ValidatedRecord


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS synced_records (
    source_name    TEXT NOT NULL,
    record_id      TEXT NOT NULL,
    event_type     TEXT NOT NULL,
    account_id     TEXT NOT NULL,
    status         TEXT NOT NULL,
    amount_cents   INTEGER,
    updated_at     TEXT NOT NULL,
    payload_json   TEXT NOT NULL,
    content_hash   TEXT NOT NULL,
    first_seen_at  TEXT NOT NULL,
    last_synced_at TEXT NOT NULL,
    PRIMARY KEY (source_name, record_id)
);

CREATE INDEX IF NOT EXISTS idx_synced_records_source_updated
    ON synced_records (source_name, updated_at);

CREATE TABLE IF NOT EXISTS dlq_records (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           TEXT NOT NULL,
    source_name      TEXT NOT NULL,
    external_id      TEXT,
    error_code       TEXT NOT NULL,
    error_message    TEXT NOT NULL,
    raw_payload_json TEXT NOT NULL,
    payload_hash     TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    UNIQUE (source_name, payload_hash)
);

CREATE INDEX IF NOT EXISTS idx_dlq_records_source_created
    ON dlq_records (source_name, created_at);

CREATE TABLE IF NOT EXISTS sync_checkpoints (
    source_name TEXT PRIMARY KEY,
    watermark   TEXT,
    last_cursor TEXT,
    last_run_id TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_runs (
    run_id          TEXT PRIMARY KEY,
    source_name     TEXT NOT NULL,
    status          TEXT NOT NULL,
    started_at      TEXT NOT NULL,
    finished_at     TEXT NOT NULL,
    duration_ms     INTEGER NOT NULL,
    watermark_start TEXT,
    watermark_end   TEXT,
    pages_fetched   INTEGER NOT NULL DEFAULT 0,
    fetched         INTEGER NOT NULL DEFAULT 0,
    upserted        INTEGER NOT NULL DEFAULT 0,
    dlq_count       INTEGER NOT NULL DEFAULT 0,
    retries         INTEGER NOT NULL DEFAULT 0,
    error_message   TEXT
);

CREATE INDEX IF NOT EXISTS idx_sync_runs_source_started
    ON sync_runs (source_name, started_at DESC);
"""

UPSERT_RECORD_SQL = """
INSERT INTO synced_records (
    source_name, record_id, event_type, account_id, status,
    amount_cents, updated_at, payload_json, content_hash,
    first_seen_at, last_synced_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source_name, record_id) DO UPDATE SET
    event_type     = excluded.event_type,
    account_id     = excluded.account_id,
    status         = excluded.status,
    amount_cents   = excluded.amount_cents,
    updated_at     = excluded.updated_at,
    payload_json   = excluded.payload_json,
    content_hash   = excluded.content_hash,
    last_synced_at = excluded.last_synced_at
WHERE excluded.updated_at >= synced_records.updated_at
"""

UPSERT_DLQ_SQL = """
INSERT INTO dlq_records (
    run_id, source_name, external_id, error_code, error_message,
    raw_payload_json, payload_hash, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source_name, payload_hash) DO UPDATE SET
    run_id        = excluded.run_id,
    external_id   = excluded.external_id,
    error_code    = excluded.error_code,
    error_message = excluded.error_message,
    created_at    = excluded.created_at
"""

UPSERT_CHECKPOINT_SQL = """
INSERT INTO sync_checkpoints (
    source_name, watermark, last_cursor, last_run_id, updated_at
) VALUES (?, ?, ?, ?, ?)
ON CONFLICT(source_name) DO UPDATE SET
    watermark = CASE
        WHEN sync_checkpoints.watermark IS NULL THEN excluded.watermark
        WHEN excluded.watermark IS NULL THEN sync_checkpoints.watermark
        WHEN excluded.watermark > sync_checkpoints.watermark THEN excluded.watermark
        ELSE sync_checkpoints.watermark
    END,
    last_cursor = CASE
        WHEN sync_checkpoints.watermark IS NULL
             OR (excluded.watermark IS NOT NULL AND excluded.watermark >= sync_checkpoints.watermark)
        THEN excluded.last_cursor
        ELSE sync_checkpoints.last_cursor
    END,
    last_run_id = CASE
        WHEN sync_checkpoints.watermark IS NULL
             OR (excluded.watermark IS NOT NULL AND excluded.watermark >= sync_checkpoints.watermark)
        THEN excluded.last_run_id
        ELSE sync_checkpoints.last_run_id
    END,
    updated_at = CASE
        WHEN sync_checkpoints.watermark IS NULL
             OR (excluded.watermark IS NOT NULL AND excluded.watermark >= sync_checkpoints.watermark)
        THEN excluded.updated_at
        ELSE sync_checkpoints.updated_at
    END
"""

INSERT_RUN_SQL = """
INSERT INTO sync_runs (
    run_id, source_name, status, started_at, finished_at, duration_ms,
    watermark_start, watermark_end, pages_fetched, fetched, upserted,
    dlq_count, retries, error_message
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


class SQLiteSink:
    """SQLite relational sink guaranteeing atomic batch commits and idempotent replays."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._memory_conn: sqlite3.Connection | None = None
        self._memory_lock = threading.Lock()
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=5.0,
            check_same_thread=(self.db_path != ":memory:"),
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        if self.db_path != ":memory:":
            conn.execute("PRAGMA journal_mode = WAL")
        return conn

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        if self.db_path == ":memory:":
            with self._memory_lock:
                if self._memory_conn is None:
                    self._memory_conn = self._open_connection()
                yield self._memory_conn
            return

        conn = self._open_connection()
        try:
            yield conn
        finally:
            conn.close()

    def init_schema(self) -> None:
        """Create required tables and indexes if they do not exist."""
        with self._connection() as conn:
            conn.executescript(SCHEMA_SQL)
            conn.commit()

    def health_check(self) -> bool:
        """Verify database reachability with a lightweight probe query."""
        try:
            with self._connection() as conn:
                row = conn.execute("SELECT 1 AS ok").fetchone()
                return bool(row and row["ok"] == 1)
        except sqlite3.Error:
            return False

    def get_checkpoint(self, source_name: str) -> dict[str, Any] | None:
        """Return the last committed watermark and cursor for a source."""
        with self._connection() as conn:
            row = conn.execute(
                """
                SELECT source_name, watermark, last_cursor, last_run_id, updated_at
                FROM sync_checkpoints
                WHERE source_name = ?
                """,
                (source_name,),
            ).fetchone()
            return dict(row) if row else None

    def commit_batch(
        self,
        *,
        run_metrics: dict[str, Any],
        valid_records: Sequence[ValidatedRecord],
        dlq_records: Sequence[DLQRecord],
        new_watermark: str | None,
        last_cursor: str | None,
    ) -> None:
        """Atomically persist upserted records, DLQ rows, checkpoint, and run audit log."""
        now_iso = _utc_now_iso()
        run_id = run_metrics["run_id"]
        source_name = run_metrics["source_name"]

        record_rows = [
            (
                rec.source_name,
                rec.record_id,
                rec.event_type,
                rec.account_id,
                rec.status,
                rec.amount_cents,
                rec.updated_at,
                rec.payload_json,
                rec.content_hash,
                now_iso,
                now_iso,
            )
            for rec in valid_records
        ]

        dlq_rows = [
            (
                run_id,
                item.source_name,
                item.external_id,
                item.error_code,
                item.error_message,
                item.raw_payload_json,
                item.payload_hash,
                now_iso,
            )
            for item in dlq_records
        ]

        with self._connection() as conn:
            with conn:
                if record_rows:
                    conn.executemany(UPSERT_RECORD_SQL, record_rows)
                if dlq_rows:
                    conn.executemany(UPSERT_DLQ_SQL, dlq_rows)
                conn.execute(
                    UPSERT_CHECKPOINT_SQL,
                    (source_name, new_watermark, last_cursor, run_id, now_iso),
                )
                conn.execute(
                    INSERT_RUN_SQL,
                    (
                        run_metrics["run_id"],
                        run_metrics["source_name"],
                        run_metrics["status"],
                        run_metrics["started_at"],
                        run_metrics["finished_at"],
                        run_metrics["duration_ms"],
                        run_metrics["watermark_start"],
                        run_metrics["watermark_end"],
                        run_metrics["pages_fetched"],
                        run_metrics["fetched"],
                        run_metrics["upserted"],
                        run_metrics["dlq_count"],
                        run_metrics["retries"],
                        run_metrics["error_message"],
                    ),
                )

    def record_failed_run(self, run_metrics: dict[str, Any]) -> None:
        """Persist a failed sync run to the audit table without advancing checkpoints."""
        with self._connection() as conn:
            with conn:
                conn.execute(
                    INSERT_RUN_SQL,
                    (
                        run_metrics["run_id"],
                        run_metrics["source_name"],
                        run_metrics["status"],
                        run_metrics["started_at"],
                        run_metrics["finished_at"],
                        run_metrics["duration_ms"],
                        run_metrics["watermark_start"],
                        run_metrics["watermark_end"],
                        run_metrics["pages_fetched"],
                        run_metrics["fetched"],
                        run_metrics["upserted"],
                        run_metrics["dlq_count"],
                        run_metrics["retries"],
                        run_metrics["error_message"],
                    ),
                )

    def list_runs(
        self,
        *,
        source_name: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        """List recent sync runs ordered newest first."""
        query = "SELECT * FROM sync_runs"
        params: list[Any] = []
        if source_name:
            query += " WHERE source_name = ?"
            params.append(source_name)
        query += " ORDER BY started_at DESC, rowid DESC LIMIT ?"
        params.append(limit)

        with self._connection() as conn:
            rows = conn.execute(query, params).fetchall()
            return [dict(row) for row in rows]

    def list_records(
        self,
        *,
        source_name: str | None = None,
        event_type: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """List synced records with optional source and event type filtering."""
        clauses: list[str] = []
        params: list[Any] = []
        if source_name:
            clauses.append("source_name = ?")
            params.append(source_name)
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type.lower())

        query = "SELECT * FROM synced_records"
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY updated_at DESC, record_id ASC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with self._connection() as conn:
            rows = conn.execute(query, params).fetchall()

        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["payload"] = json.loads(item.pop("payload_json"))
            results.append(item)
        return results

    def list_dlq(
        self,
        *,
        source_name: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """List dead-letter queue records ordered most recent first."""
        query = "SELECT * FROM dlq_records"
        params: list[Any] = []
        if source_name:
            query += " WHERE source_name = ?"
            params.append(source_name)
        query += " ORDER BY id DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with self._connection() as conn:
            rows = conn.execute(query, params).fetchall()

        results: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["raw_payload"] = json.loads(item.pop("raw_payload_json"))
            results.append(item)
        return results

    def get_stats(self) -> dict[str, int]:
        """Return aggregate row counts across core tables for health visibility."""
        with self._connection() as conn:
            records = conn.execute("SELECT COUNT(*) FROM synced_records").fetchone()[0]
            dlq = conn.execute("SELECT COUNT(*) FROM dlq_records").fetchone()[0]
            runs = conn.execute("SELECT COUNT(*) FROM sync_runs").fetchone()[0]
            checkpoints = conn.execute("SELECT COUNT(*) FROM sync_checkpoints").fetchone()[0]
        return {
            "records": records,
            "dlq": dlq,
            "runs": runs,
            "checkpoints": checkpoints,
        }
