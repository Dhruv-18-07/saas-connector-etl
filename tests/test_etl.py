"""End-to-end pytest suite backed by a live local Python http.server mock SaaS API."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
from typing import Any
from urllib.parse import parse_qs, urlparse

import pytest

from src.api import create_app
from src.connector import ConnectorConfig, SaaSConnector
from src.pipeline import ETLPipeline
from src.sink import SQLiteSink
from src.validator import parse_iso_timestamp


_UNSET: Any = object()


@dataclass
class MockServerState:
    """Mutable state shared with the live local HTTP mock SaaS server."""

    records: list[Any] = field(default_factory=list)
    auth_mode: str = "none"
    expected_token: str | None = None
    expected_basic: tuple[str, str] | None = None
    inclusive_watermark: bool = False
    forced_next_cursor: Any = _UNSET
    forced_has_more: Any = _UNSET
    fault_queue: list[tuple[int, dict[str, str], str]] = field(default_factory=list)
    requests_log: list[dict[str, Any]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)


class MockSaaSServer:
    """Live local ThreadingHTTPServer simulating a paginated, rate-limited SaaS REST API."""

    def __init__(self, state: MockServerState) -> None:
        self.state = state
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._make_handler())
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)

    def _make_handler(self):
        state = self.state

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _send_json(
                self,
                status: int,
                payload: dict[str, Any],
                extra_headers: dict[str, str] | None = None,
            ) -> None:
                body = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                if extra_headers:
                    for key, value in extra_headers.items():
                        self.send_header(key, value)
                self.end_headers()
                self.wfile.write(body)

            def _check_auth(self) -> bool:
                auth_header = self.headers.get("Authorization", "")
                if state.auth_mode == "none":
                    return True
                if state.auth_mode == "bearer":
                    return auth_header == f"Bearer {state.expected_token}"
                if state.auth_mode == "basic" and state.expected_basic is not None:
                    user, pwd = state.expected_basic
                    encoded = base64.b64encode(f"{user}:{pwd}".encode("utf-8")).decode("ascii")
                    return auth_header == f"Basic {encoded}"
                return False

            def do_GET(self) -> None:
                parsed = urlparse(self.path)
                query = {k: v[0] for k, v in parse_qs(parsed.query).items()}

                with state.lock:
                    state.requests_log.append(
                        {
                            "path": parsed.path,
                            "query": query,
                            "authorization": self.headers.get("Authorization"),
                        }
                    )

                    if parsed.path != "/v1/events":
                        self._send_json(404, {"error": "not_found"})
                        return

                    if not self._check_auth():
                        self._send_json(401, {"error": "unauthorized"})
                        return

                    if state.fault_queue:
                        status, headers, message = state.fault_queue.pop(0)
                        self._send_json(status, {"error": message}, extra_headers=headers)
                        return

                    records = list(state.records)
                    inclusive_wm = state.inclusive_watermark
                    forced_next_cursor = state.forced_next_cursor
                    forced_has_more = state.forced_has_more

                updated_after = query.get("updated_after")
                if updated_after:
                    wm_norm = parse_iso_timestamp(updated_after)
                    filtered: list[Any] = []
                    for rec in records:
                        if not isinstance(rec, dict):
                            continue
                        rec_norm = parse_iso_timestamp(rec.get("updated_at"))
                        if rec_norm is None or wm_norm is None:
                            continue
                        if (inclusive_wm and rec_norm >= wm_norm) or (
                            not inclusive_wm and rec_norm > wm_norm
                        ):
                            filtered.append(rec)
                    records = filtered

                limit = int(query.get("limit", "50"))

                if "page" in query:
                    page = int(query["page"])
                    start = (page - 1) * limit
                    end = start + limit
                    chunk = records[start:end]
                    self._send_json(
                        200,
                        {
                            "data": chunk,
                            "page": page,
                            "has_more": end < len(records),
                        },
                    )
                    return

                cursor_param = query.get("cursor", "0")
                offset = int(cursor_param) if cursor_param.isdigit() else 0
                chunk = records[offset : offset + limit]
                next_offset = offset + limit
                next_cursor = (
                    forced_next_cursor
                    if forced_next_cursor is not _UNSET
                    else (str(next_offset) if next_offset < len(records) else None)
                )
                response_payload: dict[str, Any] = {
                    "data": chunk,
                    "next_cursor": next_cursor,
                }
                if forced_has_more is not _UNSET:
                    response_payload["has_more"] = forced_has_more
                self._send_json(200, response_payload)

        return Handler


@pytest.fixture()
def mock_saas():
    state = MockServerState()
    server = MockSaaSServer(state)
    try:
        yield server, state
    finally:
        server.close()


def _sample_record(
    record_id: str,
    *,
    event_type: str = "invoice",
    account_id: str = "acct_100",
    status: str = "active",
    amount_cents: int | None = 2500,
    updated_at: str = "2026-01-10T10:00:00Z",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "id": record_id,
        "event_type": event_type,
        "account_id": account_id,
        "status": status,
        "amount_cents": amount_cents,
        "updated_at": updated_at,
        "payload": payload if payload is not None else {"origin": "saas"},
    }


def test_cursor_pagination_with_bearer_auth(mock_saas, tmp_path):
    server, state = mock_saas
    state.auth_mode = "bearer"
    state.expected_token = "tok_live_abc123"
    state.records = [
        _sample_record(f"evt_{i}", updated_at=f"2026-01-10T10:0{i}:00Z", amount_cents=100 * i)
        for i in range(1, 8)
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            auth_type="bearer",
            token="tok_live_abc123",
            pagination_mode="cursor",
            page_size=3,
        )
    )

    metrics = pipeline.run_sync(source_name="stripe_billing", connector=connector)

    assert metrics.status == "succeeded"
    assert metrics.pages_fetched == 3
    assert metrics.fetched == 7
    assert metrics.upserted == 7
    assert metrics.dlq_count == 0
    assert metrics.retries == 0
    assert metrics.watermark_end == "2026-01-10T10:07:00.000000Z"

    records = sink.list_records(source_name="stripe_billing")
    assert len(records) == 7
    assert all(req["authorization"] == "Bearer tok_live_abc123" for req in state.requests_log)

    checkpoint = sink.get_checkpoint("stripe_billing")
    assert checkpoint is not None
    assert checkpoint["watermark"] == "2026-01-10T10:07:00.000000Z"


def test_page_pagination_with_basic_auth(mock_saas, tmp_path):
    server, state = mock_saas
    state.auth_mode = "basic"
    state.expected_basic = ("etl_bot", "s3cr3t")
    state.records = [
        _sample_record(f"tkt_{i}", event_type="ticket", updated_at=f"2026-01-11T08:0{i}:00Z")
        for i in range(1, 6)
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            auth_type="basic",
            username="etl_bot",
            password="s3cr3t",
            pagination_mode="page",
            page_size=2,
        )
    )

    metrics = pipeline.run_sync(source_name="zendesk_tickets", connector=connector)

    assert metrics.status == "succeeded"
    assert metrics.pages_fetched == 3
    assert metrics.fetched == 5
    assert metrics.upserted == 5
    assert [req["query"]["page"] for req in state.requests_log] == ["1", "2", "3"]
    assert len(sink.list_records(source_name="zendesk_tickets")) == 5


def test_429_retry_after_and_5xx_recovery(mock_saas, tmp_path):
    server, state = mock_saas
    state.records = [
        _sample_record("evt_r1", updated_at="2026-01-12T09:00:00Z"),
        _sample_record("evt_r2", updated_at="2026-01-12T09:05:00Z"),
        _sample_record("evt_r3", updated_at="2026-01-12T09:10:00Z"),
    ]
    state.fault_queue = [
        (429, {"Retry-After": "0.02"}, "rate_limit_exceeded"),
        (500, {}, "internal_server_error"),
        (503, {}, "service_unavailable"),
    ]

    recorded_sleeps: list[float] = []
    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            max_retries=4,
            base_backoff_seconds=0.01,
            max_backoff_seconds=0.5,
        ),
        sleep_fn=recorded_sleeps.append,
        jitter_fn=lambda _lo, _hi: 0.0,
    )

    metrics = pipeline.run_sync(source_name="rate_limited_saas", connector=connector)

    assert metrics.status == "succeeded"
    assert metrics.retries == 3
    assert metrics.fetched == 3
    assert metrics.upserted == 3
    assert len(recorded_sleeps) == 3
    assert recorded_sleeps[0] == pytest.approx(0.02)
    assert recorded_sleeps[1] == pytest.approx(0.02)
    assert recorded_sleeps[2] == pytest.approx(0.04)
    assert len(sink.list_records(source_name="rate_limited_saas")) == 3


def test_non_retryable_401_fails_fast_and_audits_failure(mock_saas, tmp_path):
    server, state = mock_saas
    state.auth_mode = "bearer"
    state.expected_token = "valid_token"
    state.records = [_sample_record("evt_1")]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            auth_type="bearer",
            token="wrong_token",
            max_retries=3,
            base_backoff_seconds=0.01,
        )
    )

    metrics = pipeline.run_sync(source_name="protected_crm", connector=connector)

    assert metrics.status == "failed"
    assert metrics.retries == 0
    assert "401" in (metrics.error_message or "")
    assert len(state.requests_log) == 1
    assert sink.get_checkpoint("protected_crm") is None

    runs = sink.list_runs(source_name="protected_crm")
    assert len(runs) == 1
    assert runs[0]["status"] == "failed"


def test_retry_exhaustion_preserves_checkpoint(mock_saas, tmp_path):
    server, state = mock_saas
    state.records = [_sample_record("evt_ok", updated_at="2026-01-13T12:00:00Z")]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            max_retries=2,
            base_backoff_seconds=0.005,
            max_backoff_seconds=0.05,
        ),
        sleep_fn=lambda _d: None,
    )

    first = pipeline.run_sync(source_name="crm_sync", connector=connector)
    assert first.status == "succeeded"
    assert first.watermark_end == "2026-01-13T12:00:00.000000Z"

    # Exhaust retries on the next run; checkpoint must remain at the prior committed watermark.
    state.fault_queue = [
        (503, {}, "down_1"),
        (503, {}, "down_2"),
        (503, {}, "down_3"),
    ]
    second = pipeline.run_sync(source_name="crm_sync", connector=connector)

    assert second.status == "failed"
    assert second.retries == 2
    assert sink.get_checkpoint("crm_sync")["watermark"] == "2026-01-13T12:00:00.000000Z"
    assert len(sink.list_runs(source_name="crm_sync")) == 2


def test_idempotent_resync_incremental_watermark_and_stale_guard(mock_saas, tmp_path):
    server, state = mock_saas
    state.inclusive_watermark = True
    state.records = [
        _sample_record("evt_1", amount_cents=1000, updated_at="2026-01-14T10:00:00Z"),
        _sample_record("evt_2", amount_cents=2000, status="pending", updated_at="2026-01-14T10:10:00Z"),
        _sample_record("evt_3", amount_cents=3000, updated_at="2026-01-14T10:20:00Z"),
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(ConnectorConfig(base_url=server.base_url))

    # Run 1: initial sync
    run1 = pipeline.run_sync(source_name="billing", connector=connector)
    assert run1.status == "succeeded"
    assert run1.upserted == 3
    initial_rows = {r["record_id"]: r for r in sink.list_records(source_name="billing")}
    evt2_first_seen = initial_rows["evt_2"]["first_seen_at"]

    # Run 2: full replay of identical dataset must not create duplicates
    run2 = pipeline.run_sync(source_name="billing", connector=connector, full_refresh=True)
    assert run2.status == "succeeded"
    assert run2.upserted == 3
    replayed_rows = {r["record_id"]: r for r in sink.list_records(source_name="billing")}
    assert len(replayed_rows) == 3
    assert replayed_rows["evt_2"]["first_seen_at"] == evt2_first_seen

    # Mutate evt_2 and add evt_4; run incremental sync with inclusive watermark overlap
    state.records[1] = _sample_record(
        "evt_2",
        amount_cents=9900,
        status="paid",
        updated_at="2026-01-14T10:30:00Z",
        payload={"version": 2},
    )
    state.records.append(
        _sample_record("evt_4", amount_cents=4500, updated_at="2026-01-14T10:40:00Z")
    )

    run3 = pipeline.run_sync(source_name="billing", connector=connector)
    assert run3.status == "succeeded"
    # Default 1s lookback window shifts query watermark back by 1s to capture exact timestamp ties
    assert state.requests_log[-1]["query"]["updated_after"] == "2026-01-14T10:19:59.000000Z"
    assert run3.watermark_end == "2026-01-14T10:40:00.000000Z"

    after_inc = {r["record_id"]: r for r in sink.list_records(source_name="billing")}
    assert len(after_inc) == 4
    assert after_inc["evt_2"]["amount_cents"] == 9900
    assert after_inc["evt_2"]["status"] == "paid"
    assert after_inc["evt_2"]["payload"] == {"version": 2}
    assert after_inc["evt_2"]["first_seen_at"] == evt2_first_seen

    # Stale out-of-order replay with older updated_at must not overwrite newer state
    state.records = [
        _sample_record(
            "evt_2",
            amount_cents=100,
            status="pending",
            updated_at="2026-01-14T09:00:00Z",
        )
    ]
    run4 = pipeline.run_sync(source_name="billing", connector=connector, full_refresh=True)
    assert run4.status == "succeeded"

    after_stale = {r["record_id"]: r for r in sink.list_records(source_name="billing")}
    assert after_stale["evt_2"]["amount_cents"] == 9900
    assert after_stale["evt_2"]["status"] == "paid"
    assert after_stale["evt_2"]["updated_at"] == "2026-01-14T10:30:00.000000Z"


def test_dlq_isolation_and_idempotent_dlq_replay(mock_saas, tmp_path):
    server, state = mock_saas
    state.records = [
        _sample_record("good_1", event_type="feedback", updated_at="2026-01-15T10:00:00Z"),
        {
            "event_type": "feedback",
            "account_id": "acct_1",
            "updated_at": "2026-01-15T10:01:00Z",
        },
        {
            "id": "bad_ts",
            "event_type": "invoice",
            "account_id": "acct_1",
            "updated_at": "not-a-timestamp",
        },
        {
            "id": "bad_amount_and_type",
            "event_type": "invalid_kind",
            "account_id": "acct_1",
            "amount_cents": -50,
            "updated_at": "2026-01-15T10:02:00Z",
        },
        "corrupted_non_object_row",
        _sample_record("good_2", event_type="ticket", updated_at="2026-01-15T10:05:00+05:30"),
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(ConnectorConfig(base_url=server.base_url))

    run1 = pipeline.run_sync(source_name="feedback_hub", connector=connector)

    assert run1.status == "succeeded"
    assert run1.fetched == 6
    assert run1.upserted == 2
    assert run1.dlq_count == 4

    valid_rows = sink.list_records(source_name="feedback_hub")
    dlq_rows = sink.list_dlq(source_name="feedback_hub")
    assert len(valid_rows) == 2
    assert len(dlq_rows) == 4

    by_ext_id = {row["external_id"]: row for row in dlq_rows}
    assert "updated_at" in by_ext_id["bad_ts"]["error_message"]
    assert "event_type" in by_ext_id["bad_amount_and_type"]["error_message"]
    assert "amount_cents" in by_ext_id["bad_amount_and_type"]["error_message"]
    assert any(row["error_code"] == "INVALID_RECORD_TYPE" for row in dlq_rows)

    # Full replay of the same dirty batch must keep both synced_records and dlq_records deduplicated
    run2 = pipeline.run_sync(source_name="feedback_hub", connector=connector, full_refresh=True)
    assert run2.status == "succeeded"
    assert len(sink.list_records(source_name="feedback_hub")) == 2
    assert len(sink.list_dlq(source_name="feedback_hub")) == 4


def test_flask_control_plane_api_end_to_end(mock_saas, tmp_path):
    server, state = mock_saas
    state.auth_mode = "bearer"
    state.expected_token = "api_secret"
    state.records = [
        _sample_record(
            "inv_1",
            event_type="invoice",
            amount_cents=5000,
            updated_at="2026-01-16T11:00:00Z",
            payload={"currency": "INR"},
        ),
        _sample_record(
            "fb_1",
            event_type="feedback",
            amount_cents=None,
            updated_at="2026-01-16T11:05:00Z",
            payload={"sentiment": "positive"},
        ),
        {
            "id": "bad_1",
            "event_type": "invoice",
            "account_id": "",
            "updated_at": "2026-01-16T11:06:00Z",
        },
    ]
    state.fault_queue = [(429, {"Retry-After": "0.01"}, "slow_down")]

    app = create_app(db_path=str(tmp_path / "api_etl.db"))
    client = app.test_client()

    # 1. Health check before any sync
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    health_data = health_resp.get_json()
    assert health_data["status"] == "ok"
    assert health_data["database"] == "ready"
    assert health_data["stats"]["records"] == 0

    # 2. Invalid sync payload returns 400
    bad_sync = client.post("/sync", json={"source_name": "only_name"})
    assert bad_sync.status_code == 400
    assert "base_url" in bad_sync.get_json()["error"]

    # 3. Valid sync triggers connector -> validator/DLQ -> SQLite sink
    sync_resp = client.post(
        "/sync",
        json={
            "source_name": "enterpret_feedback",
            "base_url": server.base_url,
            "endpoint": "/v1/events",
            "auth": {"type": "bearer", "token": "api_secret"},
            "pagination_mode": "cursor",
            "page_size": 2,
            "max_retries": 3,
            "base_backoff_seconds": 0.01,
        },
    )
    assert sync_resp.status_code == 200
    sync_metrics = sync_resp.get_json()
    assert sync_metrics["status"] == "succeeded"
    assert sync_metrics["fetched"] == 3
    assert sync_metrics["upserted"] == 2
    assert sync_metrics["dlq_count"] == 1
    assert sync_metrics["retries"] == 1
    assert sync_metrics["duration_ms"] >= 0

    # 4. Query /records with event_type filter
    rec_resp = client.get("/records?source_name=enterpret_feedback&event_type=invoice")
    assert rec_resp.status_code == 200
    rec_data = rec_resp.get_json()
    assert rec_data["count"] == 1
    assert rec_data["records"][0]["record_id"] == "inv_1"
    assert rec_data["records"][0]["payload"] == {"currency": "INR"}

    # 5. Query /dlq
    dlq_resp = client.get("/dlq?source_name=enterpret_feedback")
    assert dlq_resp.status_code == 200
    dlq_data = dlq_resp.get_json()
    assert dlq_data["count"] == 1
    assert dlq_data["dlq"][0]["external_id"] == "bad_1"

    # 6. Trigger an upstream 401 failure and inspect /runs
    fail_resp = client.post(
        "/sync",
        json={
            "source_name": "enterpret_feedback",
            "base_url": server.base_url,
            "auth": {"type": "bearer", "token": "bad_secret"},
        },
    )
    assert fail_resp.status_code == 502
    assert fail_resp.get_json()["status"] == "failed"

    runs_resp = client.get("/runs?source_name=enterpret_feedback")
    assert runs_resp.status_code == 200
    runs_data = runs_resp.get_json()
    assert runs_data["count"] == 2
    assert {r["status"] for r in runs_data["runs"]} == {"succeeded", "failed"}

    # 7. Health stats reflect committed data
    health_after = client.get("/health").get_json()
    assert health_after["stats"]["records"] == 2
    assert health_after["stats"]["dlq"] == 1
    assert health_after["stats"]["runs"] == 2


def test_incomplete_pagination_and_cursor_cycle_fail_without_committing(mock_saas, tmp_path):
    server, state = mock_saas
    # Page 1 has a newer timestamp than Page 2; truncating at max_pages=1 must fail so Page 2 is never lost
    state.records = [
        _sample_record("evt_new", updated_at="2026-01-17T12:00:00Z"),
        _sample_record("evt_old", updated_at="2026-01-17T10:00:00Z"),
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)

    # 1. Truncated cursor pagination (max_pages=1 while next_cursor remains)
    truncated_connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            pagination_mode="cursor",
            page_size=1,
            max_pages=1,
        )
    )
    trunc_metrics = pipeline.run_sync(source_name="paged_crm", connector=truncated_connector)
    assert trunc_metrics.status == "failed"
    assert "max_pages=1" in (trunc_metrics.error_message or "")
    assert sink.list_records(source_name="paged_crm") == []
    assert sink.get_checkpoint("paged_crm") is None

    # 2. Truncated page-number pagination (max_pages=1 while has_more is True)
    truncated_page_connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            pagination_mode="page",
            page_size=1,
            max_pages=1,
        )
    )
    trunc_page_metrics = pipeline.run_sync(source_name="paged_crm", connector=truncated_page_connector)
    assert trunc_page_metrics.status == "failed"
    assert "max_pages=1" in (trunc_page_metrics.error_message or "")
    assert sink.list_records(source_name="paged_crm") == []
    assert sink.get_checkpoint("paged_crm") is None

    # 3. Repeated cursor cycle must fail instead of terminating as success
    state.forced_next_cursor = "stuck_cursor"
    cycle_connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            pagination_mode="cursor",
            page_size=1,
            max_pages=5,
        )
    )
    cycle_metrics = pipeline.run_sync(source_name="paged_crm", connector=cycle_connector)
    assert cycle_metrics.status == "failed"
    assert "cycle" in (cycle_metrics.error_message or "").lower()
    assert sink.list_records(source_name="paged_crm") == []
    assert sink.get_checkpoint("paged_crm") is None

    # 4. Falsy non-string next_cursor values (0, False, []) must fail closed instead of breaking as done
    for bad_cursor in (0, False, []):
        state.forced_next_cursor = bad_cursor
        bad_cursor_connector = SaaSConnector(
            ConnectorConfig(
                base_url=server.base_url,
                pagination_mode="cursor",
                page_size=1,
                max_pages=5,
            )
        )
        bad_metrics = pipeline.run_sync(source_name="paged_crm", connector=bad_cursor_connector)
        assert bad_metrics.status == "failed"
        assert "non-string next_cursor" in (bad_metrics.error_message or "")
        assert sink.list_records(source_name="paged_crm") == []
        assert sink.get_checkpoint("paged_crm") is None

    # 5. Cursor-mode response advertising has_more=True without a usable next_cursor must fail closed
    state.forced_next_cursor = None
    state.forced_has_more = True
    mismatch_connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            pagination_mode="cursor",
            page_size=1,
            max_pages=5,
        )
    )
    mismatch_metrics = pipeline.run_sync(source_name="paged_crm", connector=mismatch_connector)
    assert mismatch_metrics.status == "failed"
    assert "without a usable next_cursor" in (mismatch_metrics.error_message or "")
    assert sink.list_records(source_name="paged_crm") == []
    assert sink.get_checkpoint("paged_crm") is None


def test_watermark_lookback_captures_exact_timestamp_tie_under_strict_filter(mock_saas, tmp_path):
    server, state = mock_saas
    # Strict '>' updated_after filtering on upstream SaaS API
    state.inclusive_watermark = False
    state.records = [
        _sample_record("evt_1", updated_at="2026-01-18T10:00:00Z"),
        _sample_record("evt_2", updated_at="2026-01-18T10:10:00Z"),
    ]

    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(base_url=server.base_url, watermark_lookback_seconds=1.0)
    )

    run1 = pipeline.run_sync(source_name="strict_saas", connector=connector)
    assert run1.status == "succeeded"
    assert run1.watermark_end == "2026-01-18T10:10:00.000000Z"

    # A new record arrives with the exact same timestamp as the committed checkpoint
    state.records.append(_sample_record("evt_2_tie", updated_at="2026-01-18T10:10:00Z"))

    run2 = pipeline.run_sync(source_name="strict_saas", connector=connector)
    assert run2.status == "succeeded"
    assert state.requests_log[-1]["query"]["updated_after"] == "2026-01-18T10:09:59.000000Z"

    record_ids = {r["record_id"] for r in sink.list_records(source_name="strict_saas")}
    assert record_ids == {"evt_1", "evt_2", "evt_2_tie"}
    assert sink.get_checkpoint("strict_saas")["watermark"] == "2026-01-18T10:10:00.000000Z"


def test_retry_after_respected_within_budget_and_deferred_when_over_budget(mock_saas, tmp_path):
    server, state = mock_saas
    state.records = [_sample_record("evt_ra", updated_at="2026-01-19T08:00:00Z")]

    # 1. Retry-After (2.5s) larger than max_backoff_seconds (0.5s) but within max_retry_after_seconds (10.0s)
    #    must be respected verbatim instead of silently clamped to 0.5s
    state.fault_queue = [(429, {"Retry-After": "2.5"}, "rate_limited")]
    sleeps: list[float] = []
    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)
    connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            max_retries=2,
            base_backoff_seconds=0.05,
            max_backoff_seconds=0.5,
            max_retry_after_seconds=10.0,
        ),
        sleep_fn=sleeps.append,
    )

    ok_metrics = pipeline.run_sync(source_name="quota_api", connector=connector)
    assert ok_metrics.status == "succeeded"
    assert ok_metrics.retries == 1
    assert sleeps == [pytest.approx(2.5)]

    # 2. Retry-After: 120 exceeds max_retry_after_seconds (30.0s) -> fails/defers immediately without retrying early
    state.fault_queue = [(429, {"Retry-After": "120"}, "long_cooldown")]
    defer_sleeps: list[float] = []
    defer_connector = SaaSConnector(
        ConnectorConfig(
            base_url=server.base_url,
            max_retries=3,
            max_backoff_seconds=5.0,
            max_retry_after_seconds=30.0,
        ),
        sleep_fn=defer_sleeps.append,
    )

    deferred = pipeline.run_sync(source_name="quota_api", connector=defer_connector)
    assert deferred.status == "failed"
    assert deferred.retries == 0
    assert defer_sleeps == []
    assert "120.00s" in (deferred.error_message or "")
    assert "30.00s" in (deferred.error_message or "")
    assert sink.get_checkpoint("quota_api")["watermark"] == "2026-01-19T08:00:00.000000Z"


def test_overlapping_runs_cannot_regress_checkpoint(mock_saas, tmp_path):
    server, state = mock_saas
    sink = SQLiteSink(str(tmp_path / "etl.db"))
    pipeline = ETLPipeline(sink=sink)

    # 1. Database-level monotonic guard: delayed commit with 10:00 after 11:00 must not regress checkpoint
    state.records = [_sample_record("evt_11", updated_at="2026-01-20T11:00:00Z")]
    newer = pipeline.run_sync(
        source_name="concurrent_src",
        connector=SaaSConnector(ConnectorConfig(base_url=server.base_url)),
    )
    assert newer.status == "succeeded"
    assert sink.get_checkpoint("concurrent_src")["watermark"] == "2026-01-20T11:00:00.000000Z"

    stale_run_metrics = {
        "run_id": "delayed_run_1000",
        "source_name": "concurrent_src",
        "status": "succeeded",
        "started_at": "2026-01-20T10:00:00.000000Z",
        "finished_at": "2026-01-20T11:05:00.000000Z",
        "duration_ms": 50,
        "watermark_start": None,
        "watermark_end": "2026-01-20T10:00:00.000000Z",
        "pages_fetched": 1,
        "fetched": 0,
        "upserted": 0,
        "dlq_count": 0,
        "retries": 0,
        "error_message": None,
    }
    sink.commit_batch(
        run_metrics=stale_run_metrics,
        valid_records=[],
        dlq_records=[],
        new_watermark="2026-01-20T10:00:00.000000Z",
        last_cursor="old_cursor",
    )

    cp = sink.get_checkpoint("concurrent_src")
    assert cp is not None
    assert cp["watermark"] == "2026-01-20T11:00:00.000000Z"
    assert cp["last_run_id"] == newer.run_id

    # 2. Pipeline-level per-source serialization across concurrent threads
    state.records = [
        _sample_record("evt_11", updated_at="2026-01-20T11:00:00Z"),
        _sample_record("evt_12", updated_at="2026-01-20T12:00:00Z"),
    ]
    entered_first = threading.Event()
    release_first = threading.Event()
    active_count = 0
    max_concurrent = 0
    counter_lock = threading.Lock()

    class BarrierConnector(SaaSConnector):
        def __init__(self, config: ConnectorConfig, *, hold: bool) -> None:
            super().__init__(config)
            self._hold = hold

        def fetch_records(self, watermark: str | None = None):
            nonlocal active_count, max_concurrent
            with counter_lock:
                active_count += 1
                max_concurrent = max(max_concurrent, active_count)
            try:
                if self._hold:
                    entered_first.set()
                    release_first.wait(timeout=3.0)
                return super().fetch_records(watermark=watermark)
            finally:
                with counter_lock:
                    active_count -= 1

    results: list[Any] = []

    def worker(hold: bool) -> None:
        conn = BarrierConnector(ConnectorConfig(base_url=server.base_url), hold=hold)
        results.append(pipeline.run_sync(source_name="concurrent_src", connector=conn))

    t1 = threading.Thread(target=worker, args=(True,))
    t2 = threading.Thread(target=worker, args=(False,))
    t1.start()
    assert entered_first.wait(timeout=2.0)
    t2.start()
    release_first.set()
    t1.join(timeout=3.0)
    t2.join(timeout=3.0)

    assert len(results) == 2
    assert all(r.status == "succeeded" for r in results)
    assert max_concurrent == 1
    assert sink.get_checkpoint("concurrent_src")["watermark"] == "2026-01-20T12:00:00.000000Z"
