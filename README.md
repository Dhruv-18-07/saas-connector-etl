# SaaS Connector ETL Pipeline

A fault-tolerant, zero-dependency-cloud Python data ingestion service that extracts paginated records from REST SaaS APIs, validates schemas deterministically with dead-letter queue (DLQ) isolation, commits idempotent upserts transactionally to SQLite, and exposes a Flask control-plane REST API.

Built with Python standard library (`urllib`, `sqlite3`, `http.server`), Flask, and pytest. Runs locally or in Docker with zero paid services.

## Architecture Overview

```
+----------------------------+
|      SaaS REST Source      |
|  (Bearer/Basic Auth, 429,  |
|   5xx, Cursor/Page API)    |
+-------------+--------------+
              |
              | GET /v1/events?updated_after=<watermark>&cursor=<c>
              v
+-------------+--------------+
|      src/connector.py      |  - Cursor and page-number pagination
|    Modular REST Source     |  - Bounded exponential backoff + jitter
|                            |  - Retry-After parsing (seconds + HTTP-date)
|                            |  - Incremental UTC watermark tracking
+-------------+--------------+
              |
              v
+-------------+--------------+
|      src/validator.py      |  - Deterministic field-order validation
|  Schema Validator + DLQ    |  - Fixed-width UTC ISO-8601 normalization
|                            |  - SHA-256 content and payload hashing
+------+--------------+------+
       |              |
 Valid |              | Malformed
       v              v
+------+--------------+------+
|        src/sink.py         |  Single Atomic SQLite Transaction (WAL):
|  Transactional SQLite Sink |  1. INSERT ... ON CONFLICT DO UPDATE (UPSERT)
|                            |     with stale-write watermark guard
|                            |  2. Deduplicated DLQ insert (dlq_records)
|                            |  3. Checkpoint persistence (sync_checkpoints)
|                            |  4. Run audit log insert (sync_runs)
+-------------+--------------+
              ^
              | Orchestrated by src/pipeline.py (RunMetrics)
              |
+-------------+--------------+
|         src/api.py         |  Control-Plane REST API:
|    Flask Control Plane     |  GET  /health
|                            |  POST /sync
|                            |  GET  /runs
|                            |  GET  /records
|                            |  GET  /dlq
+----------------------------+
```

## Key Engineering Features

- **Resilient Extraction (`src/connector.py`)**: Supports Bearer and Basic authentication, cursor and page pagination with fail-closed truncation and cycle detection, fail-fast on non-retryable 4xx responses (400/401/403/404), bounded exponential backoff with jitter on `429`/`5xx`, and explicit `Retry-After` budget compliance (honors delays up to `max_retry_after_seconds` verbatim and fails/defers when exceeded rather than hammering rate-limited APIs early).
- **Incremental Overlap Window**: Uses a configurable `watermark_lookback_seconds` (default `1.0s`) when querying `updated_after`, safely capturing exact same-timestamp ties and visibility delays within that lookback window even against upstream APIs that filter with strict `>`, while relying on the idempotent sink to deduplicate boundary overlap. Late-arriving records backdated older than `checkpoint - watermark_lookback_seconds` require a wider lookback window or periodic `full_refresh=True` backfill.
- **Deterministic Validation & DLQ (`src/validator.py`)**: Validates fields in fixed order, normalizes timestamps to fixed-width UTC (`%Y-%m-%dT%H:%M:%S.%fZ`), computes deterministic SHA-256 hashes, and isolates bad or non-object payloads without halting valid records in the same batch.
- **Transactional Idempotency & Monotonic Checkpoints (`src/sink.py`, `src/pipeline.py`)**: Serializes concurrent runs per source in-process and enforces monotonic checkpoint updates in SQLite WAL (`sync_checkpoints` never regresses on delayed commits). Commits `synced_records` upserts (with `WHERE excluded.updated_at >= synced_records.updated_at` stale-write guard), `dlq_records`, `sync_checkpoints`, and `sync_runs` inside one atomic transaction.
- **Structured Observability (`src/pipeline.py`)**: Tracks `fetched`, `upserted`, `dlq_count`, `retries`, `pages_fetched`, `watermark_start`, `watermark_end`, and `duration_ms` for every succeeded or failed run.
- **Control-Plane REST API (`src/api.py`)**: Clean Flask application factory exposing sync execution, health stats, audit history, filtered record queries, and DLQ inspection.

## Project Structure

```
saas-connector-etl/
├── ARCHITECTURE.md      # Deep dive: idempotency, retries, schema evolution, PostgreSQL scaling
├── Dockerfile           # Non-root Python 3.12-slim container with built-in healthcheck
├── README.md
├── pytest.ini
├── requirements.txt
├── src/
│   ├── __init__.py
│   ├── connector.py     # Paginated REST source connector with auth & retry/backoff
│   ├── validator.py     # Deterministic schema validator & DLQ router
│   ├── sink.py          # Atomic SQLite sink (UPSERT, DLQ, checkpoints, run audit log)
│   ├── pipeline.py      # End-to-end orchestrator & per-run telemetry
│   └── api.py           # Flask control-plane REST API
└── tests/
    └── test_etl.py      # End-to-end pytest suite using a live local http.server mock API
```

## Quickstart

### 1. Local Setup

```bash
pip install -r requirements.txt
```

### 2. Run the Test Suite

```bash
pytest -v
```

### 3. Start the Control-Plane API

```bash
python -m src.api
```

By default, the API listens on `http://0.0.0.0:8000` and stores SQLite state at `./data/etl.db` (configurable via `HOST`, `PORT`, and `ETL_DB_PATH`).

### 4. Run with Docker

```bash
docker build -t saas-connector-etl .
docker run --rm -p 8000:8000 -v $(pwd)/data:/app/data saas-connector-etl
```

## API Examples

### Health Check

```bash
curl http://127.0.0.1:8000/health
```

```json
{
  "database": "ready",
  "stats": {
    "checkpoints": 1,
    "dlq": 1,
    "records": 2,
    "runs": 1
  },
  "status": "ok"
}
```

### Trigger an Incremental Sync

To try `/sync` against a local API process (`python -m src.api`) without an external SaaS account, start a minimal local mock source on `127.0.0.1:9000` in a second terminal:

```bash
python -c "import json; from http.server import BaseHTTPRequestHandler, HTTPServer
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({'data': [
            {'id': 'inv_1', 'event_type': 'invoice', 'account_id': 'acct_1', 'amount_cents': 5000, 'updated_at': '2026-01-16T11:00:00Z'},
            {'id': 'bad_1', 'event_type': 'invoice', 'account_id': '', 'updated_at': '2026-01-16T11:06:00Z'}
        ], 'next_cursor': None}).encode()
        self.send_response(200); self.send_header('Content-Type', 'application/json'); self.end_headers(); self.wfile.write(body)
HTTPServer(('127.0.0.1', 9000), H).serve_forever()"
```

> **Note for Docker runs**: Inside a Docker container, `127.0.0.1` refers to the container itself. When running the API in Docker, bind the host mock server to `0.0.0.0:9000` and set `base_url` to a container-reachable address such as `http://host.docker.internal:9000` (Docker Desktop) or a shared Docker network service name.

Then trigger a sync against `http://127.0.0.1:9000` (or any source/adapter matching the expected JSON schema: record fields `id`, `event_type`, `account_id`, `updated_at`, plus optional `status`, `amount_cents`, `payload`, wrapped in `{"data": [...], "next_cursor": "<token>|null"}` for `pagination_mode: "cursor"` or `{"data": [...], "has_more": true|false}` / `{"data": [...], "total_pages": N}` for `pagination_mode: "page"`):

```bash
curl -X POST http://127.0.0.1:8000/sync \
  -H "Content-Type: application/json" \
  -d '{
    "source_name": "stripe_billing",
    "base_url": "http://127.0.0.1:9000",
    "endpoint": "/v1/events",
    "auth": {"type": "bearer", "token": "tok_live_123"},
    "pagination_mode": "cursor",
    "page_size": 50,
    "max_retries": 4,
    "max_retry_after_seconds": 30.0,
    "watermark_lookback_seconds": 1.0,
    "full_refresh": false
  }'
```

```json
{
  "dlq_count": 1,
  "duration_ms": 14,
  "error_message": null,
  "fetched": 2,
  "finished_at": "2026-01-16T11:10:00.120000Z",
  "pages_fetched": 1,
  "retries": 0,
  "run_id": "a9c8f1d4e2b34c5a9876543210fedcba",
  "source_name": "stripe_billing",
  "started_at": "2026-01-16T11:10:00.106000Z",
  "status": "succeeded",
  "upserted": 1,
  "watermark_end": "2026-01-16T11:06:00.000000Z",
  "watermark_start": null
}
```

### Inspect Audit Runs, Records, and DLQ

```bash
curl "http://127.0.0.1:8000/runs?source_name=stripe_billing&limit=10"
curl "http://127.0.0.1:8000/records?source_name=stripe_billing&event_type=invoice&limit=50"
curl "http://127.0.0.1:8000/dlq?source_name=stripe_billing&limit=50"
```

## Test Coverage

All tests in `tests/test_etl.py` run against a live local Python `ThreadingHTTPServer` bound to an ephemeral loopback port (no HTTP mocking libraries):

| Test Case | Behavior Verified |
| --- | --- |
| `test_cursor_pagination_with_bearer_auth` | Multi-page cursor traversal, `Bearer` auth header propagation, checkpoint persistence |
| `test_page_pagination_with_basic_auth` | Page-number pagination (`page=1..N`), `Basic` auth header encoding |
| `test_429_retry_after_and_5xx_recovery` | Automatic recovery across `429` (`Retry-After`), `500`, and `503` with bounded exponential backoff |
| `test_non_retryable_401_fails_fast_and_audits_failure` | Immediate fail-fast on `401` (`retries == 0`), failed run audit log, no checkpoint mutation |
| `test_retry_exhaustion_preserves_checkpoint` | Retry ceiling enforcement on persistent `503` while preserving last committed watermark |
| `test_idempotent_resync_incremental_watermark_and_stale_guard` | Zero duplicate rows on replay, incremental `updated_after` query, in-place update preserving `first_seen_at`, out-of-order stale write protection |
| `test_dlq_isolation_and_idempotent_dlq_replay` | Isolating malformed and non-object records to DLQ without blocking valid records, deduplicated DLQ replay |
| `test_flask_control_plane_api_end_to_end` | Live integration across `/health`, `/sync`, `/runs`, `/records`, and `/dlq` including `400` and `502` responses |
| `test_incomplete_pagination_and_cursor_cycle_fail_without_committing` | Fail-closed handling on `max_pages` truncation (cursor and page modes), repeated cursor loops, falsy non-string cursors (`0`, `False`, `[]`), and `has_more=true` without a cursor |
| `test_watermark_lookback_captures_exact_timestamp_tie_under_strict_filter` | Overlap lookback window capturing later-arriving records sharing the exact checkpoint timestamp under strict `>` filtering |
| `test_retry_after_respected_within_budget_and_deferred_when_over_budget` | Verbatim `Retry-After` compliance within budget (without clamping to `max_backoff_seconds`) and immediate fail/defer when exceeding `max_retry_after_seconds` |
| `test_overlapping_runs_cannot_regress_checkpoint` | Monotonic SQL checkpoint guard against delayed commits plus per-source serialization across concurrent threads |

See [ARCHITECTURE.md](ARCHITECTURE.md) for detailed design tradeoffs, idempotency invariants, schema evolution strategy, and the PostgreSQL scaling path.
