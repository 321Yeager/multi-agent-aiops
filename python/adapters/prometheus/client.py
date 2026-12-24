"""Prometheus HTTP API adapter.

Supports instant and range queries, strict response validation and bounded
retries for transport errors, timeouts, HTTP 429 and HTTP 5xx. Query errors
(HTTP 4xx) are never retried because they usually indicate invalid PromQL.
"""

import asyncio
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

import httpx

logger = logging.getLogger(__name__)

PromQLValue = tuple[list[dict[str, str]], float]


class PrometheusError(RuntimeError):
    """Base error for Prometheus adapter failures."""


class PrometheusQueryError(PrometheusError):
    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class MetricSample:
    labels: dict[str, str]
    value: float
    timestamp: Optional[datetime] = None


@dataclass(frozen=True)
class MetricSeries:
    labels: dict[str, str]
    samples: tuple[MetricSample, ...]


@dataclass(frozen=True)
class QueryResult:
    """Normalized result with diagnostics for ignored malformed samples."""

    result_type: str
    series: tuple[MetricSeries, ...]
    vector: tuple[MetricSample, ...] = field(default_factory=tuple)
    scalar: Optional[MetricSample] = None
    skipped_samples: int = 0


class PrometheusClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 5.0,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.2,
        transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("Prometheus URL must use http or https")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        if not 0 <= max_retries <= 5:
            raise ValueError("max_retries must be between 0 and 5")
        if retry_backoff_seconds < 0:
            raise ValueError("retry_backoff_seconds cannot be negative")
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self._client = httpx.AsyncClient(
            base_url=self.base_url,
            timeout=timeout_seconds,
            transport=transport,
            trust_env=False,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> "PrometheusClient":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        await self.close()

    async def query(self, promql: str, at: Optional[datetime] = None) -> QueryResult:
        params: dict[str, Any] = {"query": promql}
        if at is not None:
            _validate_timezone(at)
            params["time"] = _format_time(at)
        payload = await self._get("/api/v1/query", params)
        return _normalize_response(payload)

    async def query_range(
        self,
        promql: str,
        start: datetime,
        end: datetime,
        step: float,
    ) -> QueryResult:
        _validate_timezone(start)
        _validate_timezone(end)
        if end < start:
            raise ValueError("end must not be earlier than start")
        if not math.isfinite(step) or step <= 0:
            raise ValueError("step must be a positive finite number")
        payload = await self._get(
            "/api/v1/query_range",
            {
                "query": promql,
                "start": _format_time(start),
                "end": _format_time(end),
                "step": f"{step:g}",
            },
        )
        result = _normalize_response(payload)
        if result.result_type != "matrix":
            raise PrometheusQueryError("Range query must return a matrix result")
        return result

    async def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(self.max_retries + 1):
            try:
                response = await self._client.get(path, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt == self.max_retries:
                    raise PrometheusError(
                        f"Prometheus request failed after {attempt + 1} attempts: {exc}"
                    ) from exc
                await self._backoff(attempt)
                continue

            if response.status_code == 429 or response.status_code >= 500:
                if attempt == self.max_retries:
                    raise PrometheusError(
                        f"Prometheus returned HTTP {response.status_code} after "
                        f"{attempt + 1} attempts"
                    )
                await self._backoff(attempt, response.headers.get("Retry-After"))
                continue

            try:
                payload = response.json()
            except ValueError as exc:
                raise PrometheusQueryError(
                    "Prometheus returned invalid JSON", response.status_code
                ) from exc
            if response.is_error:
                raise PrometheusQueryError(
                    _error_message(payload, response.status_code), response.status_code
                )
            if not isinstance(payload, dict) or payload.get("status") != "success":
                message = (
                    payload.get("error", "unsuccessful response")
                    if isinstance(payload, dict)
                    else "invalid response"
                )
                raise PrometheusQueryError(f"Prometheus query failed: {message}")
            if not isinstance(payload.get("data"), dict):
                raise PrometheusQueryError("Prometheus response is missing data")
            return payload["data"]
        raise AssertionError("unreachable")

    async def _backoff(self, attempt: int, retry_after: Optional[str] = None) -> None:
        delay = self.retry_backoff_seconds * (2**attempt)
        if retry_after:
            try:
                delay = max(delay, float(retry_after))
            except ValueError:
                pass
        logger.warning("Prometheus 请求失败，%.2f 秒后重试", delay)
        await asyncio.sleep(delay)


def _normalize_response(data: dict[str, Any]) -> QueryResult:
    result_type = data.get("resultType")
    values = data.get("result")
    if result_type not in {"vector", "matrix", "scalar", "string"}:
        raise PrometheusQueryError(f"Unsupported Prometheus result type: {result_type}")
    if not isinstance(values, list):
        raise PrometheusQueryError("Prometheus result must be a list")

    skipped = 0
    if result_type == "vector":
        vector = []
        for item in values:
            sample = _parse_vector_item(item)
            if sample is None:
                skipped += 1
            else:
                vector.append(sample)
        return QueryResult(result_type, (), tuple(vector), skipped_samples=skipped)

    if result_type == "matrix":
        series = []
        for item in values:
            if not isinstance(item, dict) or not isinstance(item.get("values"), list):
                skipped += 1
                continue
            samples = []
            for pair in item["values"]:
                sample = _parse_pair(pair, _parse_labels(item.get("metric")))
                if sample is None:
                    skipped += 1
                else:
                    samples.append(sample)
            if samples:
                series.append(MetricSeries(samples[0].labels, tuple(samples)))
        return QueryResult(result_type, tuple(series), skipped_samples=skipped)

    if result_type == "scalar":
        # Prometheus scalar result is [timestamp, "value"], not [[...]].
        scalar = _parse_pair(values, {})
        if scalar is None:
            skipped = 1
        return QueryResult(result_type, (), scalar=scalar, skipped_samples=skipped)

    # String results carry no numeric observation and are intentionally empty.
    return QueryResult(result_type, ())


def _parse_vector_item(item: Any) -> Optional[MetricSample]:
    if not isinstance(item, dict):
        return None
    return _parse_pair(item.get("value"), _parse_labels(item.get("metric")))


def _parse_labels(raw: Any) -> dict[str, str]:
    if not isinstance(raw, dict):
        return {}
    return {str(key): str(value) for key, value in raw.items()}


def _parse_pair(pair: Any, labels: dict[str, str]) -> Optional[MetricSample]:
    if not isinstance(pair, (list, tuple)) or len(pair) != 2:
        return None
    try:
        value = float(pair[1])
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    timestamp = None
    try:
        timestamp = datetime.fromtimestamp(float(pair[0]), tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        pass
    return MetricSample(dict(labels), value, timestamp)


def _validate_timezone(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must include timezone information")


def _format_time(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _error_message(payload: Any, status_code: int) -> str:
    if isinstance(payload, dict):
        return str(payload.get("error") or f"HTTP {status_code}")
    return f"Prometheus returned HTTP {status_code}"
