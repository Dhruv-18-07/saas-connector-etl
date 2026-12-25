"""Flask control-plane REST API for triggering syncs and inspecting pipeline state."""

from __future__ import annotations

import os
from typing import Any

from flask import Flask, jsonify, request
from werkzeug.exceptions import HTTPException

from src.connector import ConnectorConfig, SaaSConnector
from src.pipeline import ETLPipeline
from src.sink import SQLiteSink
from src.validator import RecordValidator


def _parse_int_param(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = request.args.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"query parameter '{name}' must be an integer") from exc
    if value < minimum or value > maximum:
        raise ValueError(f"query parameter '{name}' must be between {minimum} and {maximum}")
    return value


def _default_source_from_env() -> dict[str, Any]:
    return {
        "source_name": os.environ.get("SOURCE_NAME", "default_saas"),
        "base_url": os.environ.get("SOURCE_BASE_URL"),
        "endpoint": os.environ.get("SOURCE_ENDPOINT", "/v1/events"),
        "auth": {
            "type": os.environ.get("SOURCE_AUTH_TYPE", "none"),
            "token": os.environ.get("SOURCE_TOKEN"),
            "username": os.environ.get("SOURCE_USERNAME"),
            "password": os.environ.get("SOURCE_PASSWORD"),
        },
        "pagination_mode": os.environ.get("SOURCE_PAGINATION_MODE", "cursor"),
    }


def create_app(
    *,
    db_path: str | None = None,
    default_source: dict[str, Any] | None = None,
) -> Flask:
    """Create and configure the Flask control-plane application."""
    app = Flask(__name__)

    resolved_db_path = db_path or os.environ.get("ETL_DB_PATH", "./data/etl.db")
    sink = SQLiteSink(resolved_db_path)
    pipeline = ETLPipeline(sink=sink, validator=RecordValidator())
    fallback_source = default_source if default_source is not None else _default_source_from_env()

    app.config["SINK"] = sink
    app.config["PIPELINE"] = pipeline

    @app.errorhandler(HTTPException)
    def handle_http_exception(exc: HTTPException):
        return jsonify({"error": exc.description or exc.name}), exc.code

    @app.get("/health")
    def health():
        db_ok = sink.health_check()
        status_code = 200 if db_ok else 503
        return (
            jsonify(
                {
                    "status": "ok" if db_ok else "degraded",
                    "database": "ready" if db_ok else "unavailable",
                    "stats": sink.get_stats() if db_ok else {},
                }
            ),
            status_code,
        )

    @app.post("/sync")
    def trigger_sync():
        if request.get_data(as_text=True).strip():
            body = request.get_json(silent=True)
            if body is None:
                return jsonify({"error": "request body must be valid JSON"}), 400
        else:
            body = {}
        if not isinstance(body, dict):
            return jsonify({"error": "request body must be a JSON object"}), 400

        source_name = body.get("source_name") or fallback_source.get("source_name")
        base_url = body.get("base_url") or fallback_source.get("base_url")
        endpoint = body.get("endpoint") or fallback_source.get("endpoint", "/v1/events")
        pagination_mode = body.get("pagination_mode") or fallback_source.get(
            "pagination_mode", "cursor"
        )

        auth_input = body.get("auth")
        if auth_input is None:
            auth_input = fallback_source.get("auth") or {}
        if not isinstance(auth_input, dict):
            return jsonify({"error": "'auth' must be a JSON object"}), 400

        full_refresh = body.get("full_refresh", False)
        if not isinstance(full_refresh, bool):
            return jsonify({"error": "'full_refresh' must be a boolean"}), 400

        if not source_name or not isinstance(source_name, str) or not source_name.strip():
            return jsonify({"error": "'source_name' is required"}), 400
        if not base_url or not isinstance(base_url, str):
            return jsonify({"error": "'base_url' is required"}), 400
        if not isinstance(endpoint, str):
            return jsonify({"error": "'endpoint' must be a string"}), 400

        for numeric_key in (
            "page_size",
            "max_pages",
            "max_retries",
            "base_backoff_seconds",
            "max_backoff_seconds",
            "max_retry_after_seconds",
            "timeout_seconds",
            "watermark_lookback_seconds",
        ):
            if numeric_key in body and isinstance(body[numeric_key], bool):
                return jsonify({"error": f"'{numeric_key}' must be a number, not a boolean"}), 400

        try:
            config = ConnectorConfig(
                base_url=base_url,
                endpoint=endpoint,
                auth_type=auth_input.get("type", "none"),
                token=auth_input.get("token"),
                username=auth_input.get("username"),
                password=auth_input.get("password"),
                pagination_mode=pagination_mode,
                page_size=int(body.get("page_size", 50)),
                max_pages=int(body.get("max_pages", 100)),
                max_retries=int(body.get("max_retries", 4)),
                base_backoff_seconds=float(body.get("base_backoff_seconds", 0.2)),
                max_backoff_seconds=float(body.get("max_backoff_seconds", 5.0)),
                max_retry_after_seconds=float(body.get("max_retry_after_seconds", 30.0)),
                timeout_seconds=float(body.get("timeout_seconds", 10.0)),
                watermark_lookback_seconds=float(body.get("watermark_lookback_seconds", 1.0)),
            )
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

        connector = SaaSConnector(config)
        metrics = pipeline.run_sync(
            source_name=source_name,
            connector=connector,
            full_refresh=full_refresh,
        )
        http_status = 200 if metrics.status == "succeeded" else 502
        return jsonify(metrics.to_dict()), http_status

    @app.get("/runs")
    def get_runs():
        try:
            limit = _parse_int_param("limit", 50, minimum=1, maximum=500)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        source_name = request.args.get("source_name")
        runs = sink.list_runs(source_name=source_name, limit=limit)
        return jsonify({"runs": runs, "count": len(runs)}), 200

    @app.get("/records")
    def get_records():
        try:
            limit = _parse_int_param("limit", 100, minimum=1, maximum=1000)
            offset = _parse_int_param("offset", 0, minimum=0, maximum=1_000_000)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        source_name = request.args.get("source_name")
        event_type = request.args.get("event_type")
        records = sink.list_records(
            source_name=source_name,
            event_type=event_type,
            limit=limit,
            offset=offset,
        )
        return jsonify({"records": records, "count": len(records)}), 200

    @app.get("/dlq")
    def get_dlq():
        try:
            limit = _parse_int_param("limit", 100, minimum=1, maximum=1000)
            offset = _parse_int_param("offset", 0, minimum=0, maximum=1_000_000)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        source_name = request.args.get("source_name")
        items = sink.list_dlq(source_name=source_name, limit=limit, offset=offset)
        return jsonify({"dlq": items, "count": len(items)}), 200

    return app


if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8000"))
    create_app().run(host=host, port=port, debug=False)
