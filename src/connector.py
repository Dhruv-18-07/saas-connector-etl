"""Modular REST SaaS source connector with auth, pagination, retries, and watermarks."""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import json
import random
import time
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
VALID_AUTH_TYPES = frozenset({"none", "bearer", "basic"})
VALID_PAGINATION_MODES = frozenset({"cursor", "page"})


class ConnectorError(Exception):
    """Raised when the SaaS source cannot be read after bounded retries or fails fast."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retries: int = 0,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.retries = retries
        self.retry_after_seconds = retry_after_seconds


@dataclass(frozen=True)
class ConnectorConfig:
    """Configuration for a REST SaaS source connector."""

    base_url: str
    endpoint: str = "/v1/events"
    auth_type: str = "none"
    token: str | None = None
    username: str | None = None
    password: str | None = None
    pagination_mode: str = "cursor"
    page_size: int = 50
    max_pages: int = 100
    max_retries: int = 4
    base_backoff_seconds: float = 0.2
    max_backoff_seconds: float = 5.0
    max_retry_after_seconds: float = 30.0
    timeout_seconds: float = 10.0
    watermark_lookback_seconds: float = 1.0
    watermark_param: str = "updated_after"
    watermark_field: str = "updated_at"
    cursor_param: str = "cursor"
    page_param: str = "page"
    limit_param: str = "limit"

    def __post_init__(self) -> None:
        if not self.base_url or not self.base_url.startswith(("http://", "https://")):
            raise ValueError("base_url must start with http:// or https://")
        if self.auth_type not in VALID_AUTH_TYPES:
            raise ValueError(f"auth_type must be one of {sorted(VALID_AUTH_TYPES)}")
        if self.auth_type == "bearer" and not self.token:
            raise ValueError("token is required when auth_type is 'bearer'")
        if self.auth_type == "basic" and (not self.username or self.password is None):
            raise ValueError("username and password are required when auth_type is 'basic'")
        if self.pagination_mode not in VALID_PAGINATION_MODES:
            raise ValueError(f"pagination_mode must be one of {sorted(VALID_PAGINATION_MODES)}")
        if self.page_size < 1:
            raise ValueError("page_size must be >= 1")
        if self.max_pages < 1:
            raise ValueError("max_pages must be >= 1")
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if self.base_backoff_seconds < 0 or self.max_backoff_seconds < 0:
            raise ValueError("backoff values must be >= 0")
        if self.max_retry_after_seconds < 0:
            raise ValueError("max_retry_after_seconds must be >= 0")
        if self.watermark_lookback_seconds < 0:
            raise ValueError("watermark_lookback_seconds must be >= 0")
        if self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0")


@dataclass
class FetchResult:
    """Structured output returned from a full paginated connector extraction."""

    records: list[Any]
    pages_fetched: int
    retries: int
    max_watermark: str | None
    last_cursor: str | None


def _normalize_utc_iso(value: Any) -> tuple[datetime, str] | None:
    """Parse an ISO-8601 timestamp into UTC datetime and fixed-width UTC string."""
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
    return dt, dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SaaSConnector:
    """Paginated REST source connector with auth, retry/backoff, and watermark tracking."""

    def __init__(
        self,
        config: ConnectorConfig,
        *,
        sleep_fn: Callable[[float], None] = time.sleep,
        jitter_fn: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self.config = config
        self._sleep = sleep_fn
        self._jitter = jitter_fn

    def _build_headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/json",
            "User-Agent": "saas-connector-etl/1.0",
        }
        if self.config.auth_type == "bearer":
            headers["Authorization"] = f"Bearer {self.config.token}"
        elif self.config.auth_type == "basic":
            raw = f"{self.config.username}:{self.config.password}".encode("utf-8")
            encoded = base64.b64encode(raw).decode("ascii")
            headers["Authorization"] = f"Basic {encoded}"
        return headers

    def _build_url(self, params: dict[str, Any]) -> str:
        base = self.config.base_url.rstrip("/") + "/"
        endpoint = self.config.endpoint.lstrip("/")
        url = urljoin(base, endpoint)
        filtered = {k: v for k, v in params.items() if v is not None}
        if filtered:
            return f"{url}?{urlencode(filtered)}"
        return url

    def _parse_retry_after(self, header_value: str | None) -> float | None:
        if not header_value:
            return None
        text = header_value.strip()
        try:
            seconds = float(text)
            return max(0.0, seconds)
        except ValueError:
            pass
        try:
            target = parsedate_to_datetime(text)
            if target.tzinfo is None:
                target = target.replace(tzinfo=timezone.utc)
            delta = (target.astimezone(timezone.utc) - datetime.now(timezone.utc)).total_seconds()
            return max(0.0, delta)
        except (TypeError, ValueError):
            return None

    def _compute_backoff(self, attempt: int) -> float:
        exp_delay = min(
            self.config.max_backoff_seconds,
            self.config.base_backoff_seconds * (2**attempt),
        )
        jitter = self._jitter(0.0, exp_delay * 0.25) if exp_delay > 0 else 0.0
        return min(self.config.max_backoff_seconds, exp_delay + jitter)

    def _request_json(self, url: str) -> tuple[dict[str, Any], int]:
        headers = self._build_headers()
        retries = 0

        for attempt in range(self.config.max_retries + 1):
            req = Request(url, headers=headers, method="GET")
            try:
                with urlopen(req, timeout=self.config.timeout_seconds) as resp:
                    raw_body = resp.read().decode("utf-8")
                    payload = json.loads(raw_body)
                    if not isinstance(payload, dict):
                        raise ConnectorError(
                            "Source API response must be a JSON object",
                            status_code=getattr(resp, "status", 200),
                            retries=retries,
                        )
                    return payload, retries
            except HTTPError as exc:
                status = exc.code
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                try:
                    body_excerpt = exc.read().decode("utf-8", errors="replace")[:200]
                finally:
                    exc.close()

                is_retryable = status in RETRYABLE_STATUS_CODES or (500 <= status < 600)
                if not is_retryable:
                    raise ConnectorError(
                        f"Non-retryable HTTP {status} from source: {body_excerpt}",
                        status_code=status,
                        retries=retries,
                    ) from exc

                parsed_retry_after = self._parse_retry_after(retry_after)
                if (
                    parsed_retry_after is not None
                    and parsed_retry_after > self.config.max_retry_after_seconds
                ):
                    raise ConnectorError(
                        f"Retry-After delay ({parsed_retry_after:.2f}s) exceeds "
                        f"max_retry_after_seconds budget ({self.config.max_retry_after_seconds:.2f}s); "
                        f"deferring sync",
                        status_code=status,
                        retries=retries,
                        retry_after_seconds=parsed_retry_after,
                    ) from exc

                if attempt >= self.config.max_retries:
                    raise ConnectorError(
                        f"Source failed with HTTP {status} after {retries} retries: {body_excerpt}",
                        status_code=status,
                        retries=retries,
                    ) from exc

                delay = (
                    parsed_retry_after
                    if parsed_retry_after is not None
                    else self._compute_backoff(attempt)
                )
                retries += 1
                self._sleep(delay)
            except (URLError, TimeoutError, OSError, HTTPException) as exc:
                if attempt >= self.config.max_retries:
                    raise ConnectorError(
                        f"Source network error after {retries} retries: {exc}",
                        status_code=None,
                        retries=retries,
                    ) from exc
                delay = self._compute_backoff(attempt)
                retries += 1
                self._sleep(delay)
            except json.JSONDecodeError as exc:
                raise ConnectorError(
                    f"Malformed JSON response from source: {exc}",
                    status_code=None,
                    retries=retries,
                ) from exc

        raise ConnectorError("Exhausted retry loop unexpectedly", retries=retries)

    @staticmethod
    def _extract_page_records(payload: dict[str, Any]) -> list[Any]:
        for key in ("data", "items", "records"):
            if key in payload:
                value = payload[key]
                if not isinstance(value, list):
                    raise ConnectorError(f"Expected list under '{key}' in source response")
                return value
        raise ConnectorError("Source response missing 'data', 'items', or 'records' array")

    def fetch_records(self, watermark: str | None = None) -> FetchResult:
        """Fetch all available pages starting from the optional incremental watermark."""
        all_records: list[Any] = []
        pages_fetched = 0
        total_retries = 0
        cursor: str | None = None
        last_cursor: str | None = None
        seen_cursors: set[str] = set()
        page_num = 1

        max_wm_dt: datetime | None = None
        max_wm_str: str | None = None
        query_watermark: str | None = watermark
        if watermark:
            parsed_initial = _normalize_utc_iso(watermark)
            if parsed_initial:
                max_wm_dt, max_wm_str = parsed_initial
                if self.config.watermark_lookback_seconds > 0:
                    shifted = max_wm_dt - timedelta(seconds=self.config.watermark_lookback_seconds)
                    query_watermark = shifted.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                else:
                    query_watermark = max_wm_str

        while True:
            params: dict[str, Any] = {self.config.limit_param: self.config.page_size}
            if query_watermark:
                params[self.config.watermark_param] = query_watermark
            if self.config.pagination_mode == "cursor":
                if cursor is not None:
                    params[self.config.cursor_param] = cursor
            else:
                params[self.config.page_param] = page_num

            url = self._build_url(params)
            try:
                payload, page_retries = self._request_json(url)
            except ConnectorError as exc:
                exc.retries += total_retries
                raise

            total_retries += page_retries
            pages_fetched += 1

            page_records = self._extract_page_records(payload)
            all_records.extend(page_records)

            for rec in page_records:
                if isinstance(rec, dict):
                    parsed = _normalize_utc_iso(rec.get(self.config.watermark_field))
                    if parsed and (max_wm_dt is None or parsed[0] > max_wm_dt):
                        max_wm_dt, max_wm_str = parsed

            if self.config.pagination_mode == "cursor":
                next_cursor = payload.get("next_cursor")
                has_more = payload.get("has_more")
                total_pages = payload.get("total_pages")
                if has_more is not None and not isinstance(has_more, bool):
                    raise ConnectorError(
                        f"Invalid non-boolean has_more from source: {has_more!r}",
                        retries=total_retries,
                    )
                if next_cursor is not None and not isinstance(next_cursor, str):
                    raise ConnectorError(
                        f"Invalid non-string next_cursor from source: {next_cursor!r}",
                        retries=total_retries,
                    )
                if next_cursor is None or next_cursor == "":
                    if has_more is True or (
                        isinstance(total_pages, int)
                        and not isinstance(total_pages, bool)
                        and total_pages > pages_fetched
                    ):
                        raise ConnectorError(
                            "Source indicated more pages without a usable next_cursor "
                            "(use pagination_mode='page' or return next_cursor)",
                            retries=total_retries,
                        )
                    break
                if next_cursor in seen_cursors:
                    raise ConnectorError(
                        f"Pagination cursor cycle detected: repeated cursor '{next_cursor}'",
                        retries=total_retries,
                    )
                if pages_fetched >= self.config.max_pages:
                    raise ConnectorError(
                        f"Pagination truncated at max_pages={self.config.max_pages} "
                        f"with remaining cursor '{next_cursor}'",
                        retries=total_retries,
                    )
                seen_cursors.add(next_cursor)
                cursor = next_cursor
                last_cursor = next_cursor
            else:
                has_more = payload.get("has_more")
                total_pages = payload.get("total_pages")
                if has_more is not None and not isinstance(has_more, bool):
                    raise ConnectorError(
                        f"Invalid non-boolean has_more from source: {has_more!r}",
                        retries=total_retries,
                    )
                if total_pages is not None and (
                    isinstance(total_pages, bool)
                    or not isinstance(total_pages, int)
                    or total_pages < 0
                ):
                    raise ConnectorError(
                        f"Invalid total_pages from source: {total_pages!r}",
                        retries=total_retries,
                    )
                if has_more is False:
                    break
                if isinstance(total_pages, int) and page_num >= total_pages:
                    break
                if has_more is None and (not page_records or len(page_records) < self.config.page_size):
                    break
                if pages_fetched >= self.config.max_pages:
                    raise ConnectorError(
                        f"Pagination truncated at max_pages={self.config.max_pages} "
                        f"with more pages remaining",
                        retries=total_retries,
                    )
                page_num += 1

        return FetchResult(
            records=all_records,
            pages_fetched=pages_fetched,
            retries=total_retries,
            max_watermark=max_wm_str,
            last_cursor=last_cursor,
        )
