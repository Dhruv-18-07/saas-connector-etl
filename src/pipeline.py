"""ETL pipeline orchestrator wiring connector, validator/DLQ, and idempotent sink."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import threading
import time
from typing import Any
import uuid

from src.connector import ConnectorError, SaaSConnector
from src.sink import SQLiteSink
from src.validator import RecordValidator, parse_iso_timestamp


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _max_watermark(candidates: list[str | None]) -> str | None:
    """Return the latest canonical fixed-width UTC watermark among non-null candidates."""
    normalized = [
        parsed
        for value in candidates
        if value is not None and (parsed := parse_iso_timestamp(value)) is not None
    ]
    return max(normalized) if normalized else None


@dataclass
class RunMetrics:
    """Structured telemetry emitted for every pipeline sync attempt."""

    run_id: str
    source_name: str
    status: str
    started_at: str
    finished_at: str
    duration_ms: int
    watermark_start: str | None
    watermark_end: str | None
    pages_fetched: int
    fetched: int
    upserted: int
    dlq_count: int
    retries: int
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class ETLPipeline:
    """Coordinates incremental extraction, deterministic validation, and atomic loading."""

    def __init__(
        self,
        sink: SQLiteSink,
        validator: RecordValidator | None = None,
    ) -> None:
        self.sink = sink
        self.validator = validator or RecordValidator()
        self._locks_guard = threading.Lock()
        self._source_locks: dict[str, threading.Lock] = {}

    def _get_source_lock(self, source_name: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._source_locks.get(source_name)
            if lock is None:
                lock = threading.Lock()
                self._source_locks[source_name] = lock
            return lock

    def run_sync(
        self,
        *,
        source_name: str,
        connector: SaaSConnector,
        full_refresh: bool = False,
    ) -> RunMetrics:
        """Execute a single end-to-end sync run serialized per source and persist audit metrics."""
        if not source_name or not source_name.strip():
            raise ValueError("source_name must be a non-empty string")
        normalized_source = source_name.strip()

        with self._get_source_lock(normalized_source):
            return self._run_sync_locked(
                normalized_source=normalized_source,
                connector=connector,
                full_refresh=full_refresh,
            )

    def _run_sync_locked(
        self,
        *,
        normalized_source: str,
        connector: SaaSConnector,
        full_refresh: bool,
    ) -> RunMetrics:
        run_id = uuid.uuid4().hex
        started_at = _utc_now_iso()
        start_monotonic = time.perf_counter()

        existing_checkpoint = self.sink.get_checkpoint(normalized_source)
        existing_watermark = existing_checkpoint["watermark"] if existing_checkpoint else None
        watermark_start = None if full_refresh else existing_watermark

        try:
            fetch_result = connector.fetch_records(watermark=watermark_start)
            batch = self.validator.validate_batch(normalized_source, fetch_result.records)

            candidate_watermarks: list[str | None] = [
                existing_watermark,
                watermark_start,
                fetch_result.max_watermark,
                *(rec.updated_at for rec in batch.valid),
            ]
            watermark_end = _max_watermark(candidate_watermarks)

            finished_at = _utc_now_iso()
            duration_ms = max(0, int((time.perf_counter() - start_monotonic) * 1000))

            metrics = RunMetrics(
                run_id=run_id,
                source_name=normalized_source,
                status="succeeded",
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=duration_ms,
                watermark_start=watermark_start,
                watermark_end=watermark_end,
                pages_fetched=fetch_result.pages_fetched,
                fetched=len(fetch_result.records),
                upserted=len(batch.valid),
                dlq_count=len(batch.dead_letters),
                retries=fetch_result.retries,
                error_message=None,
            )

            self.sink.commit_batch(
                run_metrics=metrics.to_dict(),
                valid_records=batch.valid,
                dlq_records=batch.dead_letters,
                new_watermark=watermark_end,
                last_cursor=fetch_result.last_cursor,
            )
            return metrics
        except ConnectorError as exc:
            finished_at = _utc_now_iso()
            duration_ms = max(0, int((time.perf_counter() - start_monotonic) * 1000))
            metrics = RunMetrics(
                run_id=run_id,
                source_name=normalized_source,
                status="failed",
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=duration_ms,
                watermark_start=watermark_start,
                watermark_end=existing_watermark,
                pages_fetched=0,
                fetched=0,
                upserted=0,
                dlq_count=0,
                retries=exc.retries,
                error_message=exc.message,
            )
            self.sink.record_failed_run(metrics.to_dict())
            return metrics
        except Exception as exc:
            finished_at = _utc_now_iso()
            duration_ms = max(0, int((time.perf_counter() - start_monotonic) * 1000))
            metrics = RunMetrics(
                run_id=run_id,
                source_name=normalized_source,
                status="failed",
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=duration_ms,
                watermark_start=watermark_start,
                watermark_end=existing_watermark,
                pages_fetched=0,
                fetched=0,
                upserted=0,
                dlq_count=0,
                retries=0,
                error_message=f"Unexpected pipeline error: {exc}",
            )
            self.sink.record_failed_run(metrics.to_dict())
            return metrics
