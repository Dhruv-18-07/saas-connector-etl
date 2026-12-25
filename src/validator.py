"""Deterministic record schema validator and dead-letter queue (DLQ) router."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Iterable

DEFAULT_ALLOWED_EVENT_TYPES = frozenset(
    {"ticket", "invoice", "feedback", "contact", "subscription", "usage"}
)
DEFAULT_ALLOWED_STATUSES = frozenset(
    {"active", "open", "closed", "pending", "paid", "failed", "archived"}
)


def parse_iso_timestamp(value: Any) -> str | None:
    """Validate an ISO-8601 timestamp and normalize it to fixed-width UTC."""
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if len(raw) < 19 or ("T" not in raw and " " not in raw):
        return None
    normalized = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _canonical_json(value: Any) -> str:
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    except (TypeError, ValueError):
        return json.dumps({"unserializable_repr": repr(value)}, sort_keys=True, separators=(",", ":"))


def _sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ValidatedRecord:
    """Normalized record ready for transactional idempotent sink loading."""

    record_id: str
    source_name: str
    event_type: str
    account_id: str
    status: str
    amount_cents: int | None
    updated_at: str
    payload_json: str
    content_hash: str


@dataclass(frozen=True)
class DLQRecord:
    """Malformed record isolated for inspection and downstream replay."""

    source_name: str
    external_id: str | None
    error_code: str
    error_message: str
    raw_payload_json: str
    payload_hash: str


@dataclass
class ValidationBatch:
    """Split result containing valid records and dead-lettered records."""

    valid: list[ValidatedRecord]
    dead_letters: list[DLQRecord]


class RecordValidator:
    """Deterministic schema validator routing malformed records to a DLQ."""

    def __init__(
        self,
        *,
        allowed_event_types: Iterable[str] | None = DEFAULT_ALLOWED_EVENT_TYPES,
        allowed_statuses: Iterable[str] | None = DEFAULT_ALLOWED_STATUSES,
        max_id_length: int = 128,
    ) -> None:
        self.allowed_event_types = (
            frozenset(item.lower() for item in allowed_event_types)
            if allowed_event_types is not None
            else None
        )
        self.allowed_statuses = (
            frozenset(item.lower() for item in allowed_statuses)
            if allowed_statuses is not None
            else None
        )
        self.max_id_length = max_id_length

    def validate_record(self, source_name: str, raw: Any) -> ValidatedRecord | DLQRecord:
        """Validate a single raw SaaS record deterministically."""
        if not isinstance(raw, dict):
            raw_json = _canonical_json(raw)
            return DLQRecord(
                source_name=source_name,
                external_id=None,
                error_code="INVALID_RECORD_TYPE",
                error_message=f"record must be a JSON object, got {type(raw).__name__}",
                raw_payload_json=raw_json,
                payload_hash=_sha256_hex(raw_json),
            )

        errors: list[str] = []

        # Validate fields in fixed canonical order so error strings are deterministic.
        raw_id = raw.get("id")
        record_id = ""
        if not isinstance(raw_id, str) or not raw_id.strip():
            errors.append("id: must be a non-empty string")
        elif len(raw_id.strip()) > self.max_id_length:
            errors.append(f"id: exceeds max length of {self.max_id_length}")
        else:
            record_id = raw_id.strip()

        raw_account = raw.get("account_id")
        account_id = ""
        if not isinstance(raw_account, str) or not raw_account.strip():
            errors.append("account_id: must be a non-empty string")
        elif len(raw_account.strip()) > self.max_id_length:
            errors.append(f"account_id: exceeds max length of {self.max_id_length}")
        else:
            account_id = raw_account.strip()

        raw_event_type = raw.get("event_type")
        event_type = ""
        if not isinstance(raw_event_type, str) or not raw_event_type.strip():
            errors.append("event_type: must be a non-empty string")
        else:
            candidate_event = raw_event_type.strip().lower()
            if self.allowed_event_types is not None and candidate_event not in self.allowed_event_types:
                errors.append(f"event_type: unsupported value '{candidate_event}'")
            else:
                event_type = candidate_event

        raw_status = raw.get("status", "active")
        status = "active"
        if raw_status is None:
            status = "active"
        elif not isinstance(raw_status, str) or not raw_status.strip():
            errors.append("status: must be a non-empty string")
        else:
            candidate_status = raw_status.strip().lower()
            if self.allowed_statuses is not None and candidate_status not in self.allowed_statuses:
                errors.append(f"status: unsupported value '{candidate_status}'")
            else:
                status = candidate_status

        raw_amount = raw.get("amount_cents")
        amount_cents: int | None = None
        if raw_amount is not None:
            if isinstance(raw_amount, bool) or not isinstance(raw_amount, int):
                errors.append("amount_cents: must be an integer")
            elif raw_amount < 0:
                errors.append("amount_cents: must be >= 0")
            else:
                amount_cents = raw_amount

        normalized_updated_at = parse_iso_timestamp(raw.get("updated_at"))
        if normalized_updated_at is None:
            errors.append("updated_at: must be a valid ISO-8601 timestamp")

        raw_payload = raw.get("payload", {})
        payload_json = "{}"
        if raw_payload is None:
            payload_json = "{}"
        elif not isinstance(raw_payload, dict):
            errors.append("payload: must be a JSON object")
        else:
            try:
                payload_json = json.dumps(
                    raw_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
                )
            except (TypeError, ValueError):
                errors.append("payload: must be JSON serializable")

        if errors:
            raw_json = _canonical_json(raw)
            external_id = raw_id.strip() if isinstance(raw_id, str) and raw_id.strip() else None
            return DLQRecord(
                source_name=source_name,
                external_id=external_id,
                error_code="SCHEMA_VALIDATION_ERROR",
                error_message="; ".join(errors),
                raw_payload_json=raw_json,
                payload_hash=_sha256_hex(raw_json),
            )

        assert normalized_updated_at is not None
        canonical_record = _canonical_json(
            {
                "account_id": account_id,
                "amount_cents": amount_cents,
                "event_type": event_type,
                "payload_json": payload_json,
                "record_id": record_id,
                "source_name": source_name,
                "status": status,
                "updated_at": normalized_updated_at,
            }
        )
        return ValidatedRecord(
            record_id=record_id,
            source_name=source_name,
            event_type=event_type,
            account_id=account_id,
            status=status,
            amount_cents=amount_cents,
            updated_at=normalized_updated_at,
            payload_json=payload_json,
            content_hash=_sha256_hex(canonical_record),
        )

    def validate_batch(self, source_name: str, records: Iterable[Any]) -> ValidationBatch:
        """Partition raw records into validated records and dead-letter queue entries."""
        valid: list[ValidatedRecord] = []
        dead_letters: list[DLQRecord] = []
        for raw in records:
            result = self.validate_record(source_name, raw)
            if isinstance(result, ValidatedRecord):
                valid.append(result)
            else:
                dead_letters.append(result)
        return ValidationBatch(valid=valid, dead_letters=dead_letters)
