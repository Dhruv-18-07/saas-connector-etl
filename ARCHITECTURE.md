# Architecture & Design Notes

This document describes the reliability invariants, retry model, schema evolution strategy, and horizontal scaling path for `saas-connector-etl`.

## 1. Execution Flow and Transaction Boundaries

Each `POST /sync` (or programmatic `ETLPipeline.run_sync`) executes three isolated stages:

1. **Extract (`src/connector.py`)**: Reads the last committed watermark from `sync_checkpoints` (skipped when `full_refresh=True`) and paginates the upstream REST API using cursor or page-number traversal.
2. **Validate (`src/validator.py`)**: Splits raw payloads deterministically into `ValidatedRecord` objects and `DLQRecord` objects without allowing poison rows to abort healthy records.
3. **Commit (`src/sink.py`)**: Writes all four state mutations inside a single SQLite WAL transaction (`with conn:`):
   - Upsert valid records into `synced_records`
   - Upsert malformed records into `dlq_records`
   - Advance `sync_checkpoints`
   - Append an immutable run summary to `sync_runs`

If extraction fails (auth error, malformed source envelope, or retry exhaustion), `sync_checkpoints` is never modified and a `status='failed'` row is written to `sync_runs` for operational visibility.

## 2. Idempotency Guarantees

Distributed SaaS connectors operate under at-least-once delivery semantics: network timeouts, inclusive watermark windows, or operator-triggered full refreshes routinely deliver the same record multiple times. Idempotency is enforced across five layers:

1. **Natural Composite Primary Key**: `synced_records` uses `PRIMARY KEY (source_name, record_id)`, guaranteeing that replaying a record never creates duplicate rows.
2. **Atomic Watermark + Data Commit & Monotonic Checkpoints**: Because data rows and `sync_checkpoints` commit in the same SQLite transaction, a crash mid-sync rolls back both. To protect against overlapping runs, `ETLPipeline` serializes concurrent runs per `source_name` with an in-process per-source lock, and `UPSERT_CHECKPOINT_SQL` enforces a database-level monotonic guard (`CASE WHEN excluded.watermark > sync_checkpoints.watermark ...`) so even a delayed out-of-order commit from another worker can never regress a committed checkpoint.
3. **Watermark Overlap Window for Exact Timestamp Ties**: Upstream SaaS APIs often filter `updated_after` with strict `>` semantics, which would silently miss a record committed later at the exact same timestamp as the checkpoint. By shifting the query parameter backward by `watermark_lookback_seconds` (default `1.0s`) while tracking the committed checkpoint monotonically from the prior watermark, exact timestamp ties and out-of-order visibility delays within that lookback window are captured safely and deduplicated by the idempotent sink. Note the boundary of this contract: records becoming visible later with timestamps older than `checkpoint - watermark_lookback_seconds` (for example, a record stamped `10:00` becoming readable only after the checkpoint has already reached `10:01`) are outside the 1-second overlap window and require either increasing `watermark_lookback_seconds` to exceed maximum upstream commit latency, scheduling periodic `full_refresh=True` reconciliation runs, or integrating a source-native monotonic sequence/CDC cursor.
4. **Monotonic Stale-Write Guard**: The UPSERT statement includes a version guard:
   ```sql
   ON CONFLICT(source_name, record_id) DO UPDATE SET
       ...
   WHERE excluded.updated_at >= synced_records.updated_at
   ```
   All timestamps are normalized during validation to fixed-width 27-character UTC ISO-8601 strings (`YYYY-MM-DDTHH:MM:SS.ffffffZ`). Fixed-width UTC formatting makes SQLite lexicographical comparison mathematically identical to exact chronological UTC ordering, preventing out-of-order replays from clobbering newer state while preserving `first_seen_at`.
5. **Deduplicated Dead-Letter Queue**: `dlq_records` enforces `UNIQUE (source_name, payload_hash)` using SHA-256 of canonical JSON. Replaying a dirty window updates the latest `run_id` and `created_at` without causing unbounded DLQ table growth.

## 3. Retry, Rate-Limiting, and Backoff Design

Upstream SaaS APIs impose strict per-tenant rate limits and experience transient 5xx spikes. `src/connector.py` classifies failures into two buckets:

| Condition | Policy | Rationale |
| --- | --- | --- |
| `429 Too Many Requests` | Honor `Retry-After` within `max_retry_after_seconds` budget; fail/defer if over budget | Respects provider quota windows without retrying early or blocking indefinitely |
| `500`, `502`, `503`, `504`, `5xx`, network/timeout | Retry with bounded exponential backoff + jitter | Absorbs transient upstream outages |
| `400`, `401`, `403`, `404`, non-retryable `4xx`, invalid JSON | Fail fast (`retries = 0`) | Retrying bad credentials or schemas wastes quota and delays alerting |

Backoff and pagination safety details:
- **Strict `Retry-After` Compliance with Budget Ceiling**: Parses both numeric delta-seconds (for example `Retry-After: 2.5`) and IMF-fixdate HTTP timestamps via `email.utils.parsedate_to_datetime`. Positive delays within `max_retry_after_seconds` (default `30.0s`) are honored verbatim without clamping down to `max_backoff_seconds`. If a server requests a cooldown exceeding `max_retry_after_seconds` (for example `Retry-After: 120`), the connector fails fast with a `ConnectorError` carrying `retry_after_seconds` so the caller or scheduler can defer the sync instead of violating the provider's rate limit.
- **Bounded Exponential Backoff + Jitter**: When no `Retry-After` header is present, computes `min(max_backoff_seconds, base_backoff_seconds * 2^attempt)` plus uniform jitter up to 25% of the base delay (capped at `max_backoff_seconds`) to reduce synchronized retry storms across concurrent workers.
- **Fail-Closed Pagination Safety Bounds**: Both `max_pages` truncation (when `next_cursor` or `has_more` indicates remaining pages) and repeated cursor loops (`seen_cursors`) raise `ConnectorError` rather than succeeding silently. This guarantees partial pages never advance the checkpoint watermark and permanently skip older records on un-fetched pages.

## 4. Schema Evolution Strategy

SaaS providers frequently add fields, introduce new enum values, or reshape nested metadata:

- **Typed Core Envelope + Flexible JSON Overflow**: Stable operational attributes (`record_id`, `event_type`, `account_id`, `status`, `amount_cents`, `updated_at`) live in indexed relational columns, while provider-specific nested fields live in `payload_json`. Additive upstream fields inside `payload` flow through without migrations.
- **Deterministic Change Detection**: Every `ValidatedRecord` stores a SHA-256 `content_hash` computed over canonical sorted JSON of its normalized fields, enabling downstream incremental consumers or CDC exporters to detect true state changes even when timestamps are touched without field edits.
- **Configurable Validator Rules**: `RecordValidator` accepts custom `allowed_event_types` and `allowed_statuses` sets, allowing new upstream enums to be rolled out safely via configuration.
- **Additive Relational Migrations & DLQ Replay**: New top-level promoted columns can be added as nullable columns (`ALTER TABLE synced_records ADD COLUMN ...`). If a breaking upstream change routes payloads into `dlq_records`, operators update validator rules and replay raw payloads from `dlq_records.raw_payload_json` into the pipeline without losing events.

## 5. PostgreSQL and Production Scaling Path

SQLite in WAL mode provides zero-infrastructure ACID guarantees for single-node development and small workloads, while keeping the SQL dialect directly portable to PostgreSQL:

| Layer | Current (Single-Node SQLite) | Production Scale-Out (PostgreSQL + Workers) |
| --- | --- | --- |
| **Idempotent Sink** | `INSERT ... ON CONFLICT DO UPDATE WHERE ...` | Identical PostgreSQL `INSERT ... ON CONFLICT` syntax; switch `payload_json` (`TEXT`) to `JSONB` with GIN indexes |
| **High-Throughput Writes** | `executemany` batch per sync | Stream batches into an unlogged staging table via `COPY`, then merge with a single set-based `INSERT ... SELECT ... ON CONFLICT` |
| **Concurrency Control** | Single-writer SQLite WAL + `busy_timeout` | Advisory locks (`pg_try_advisory_lock(hashtext(source_name))`) or a job queue table using `SELECT ... FOR UPDATE SKIP LOCKED` to prevent overlapping syncs per source |
| **Connection Pooling** | Per-operation SQLite connections | `psycopg` connection pool fronted by PgBouncer in transaction-pooling mode |
| **Table Growth & Retention** | Indexed B-trees on `(source_name, updated_at)` | Range-partition `synced_records` and `sync_runs` monthly by `updated_at` / `started_at` for fast pruning |
| **Execution Model** | Synchronous `POST /sync` in Flask | Async control plane enqueuing sync jobs onto Redis/SQS/Temporal workers, returning `202 Accepted` with `run_id` polling via `GET /runs` |
| **Observability** | Structured `RunMetrics` in `sync_runs` | Export `RunMetrics` counters/histograms to Prometheus and attach OpenTelemetry trace spans across connector pages and DB commits |
