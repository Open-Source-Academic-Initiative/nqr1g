import asyncio
import random
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from .config import DIRECT, SOURCES, SourceConfig, settings
from .observability import (
    record_breaker_event,
    record_socrata_error,
    record_socrata_request,
)


class RequestBudgetExceeded(Exception):
    """Raised when query budget is exhausted before Socrata can reply."""


class CircuitOpenError(Exception):
    """Raised when a source's circuit breaker is open and the call is short-circuited."""


class InvalidPayload(ValueError):
    """Una respuesta incompleta no equivale a una consulta vacía."""


@dataclass
class Batch:
    rows: list[dict]
    modified: str = ""
    stale: bool = False


SOURCE_ERRORS = (httpx.HTTPError, CircuitOpenError, RequestBudgetExceeded, InvalidPayload)


class _CircuitBreaker:
    """Per-source breaker. Opens after N consecutive failures, cools down for K seconds.

    Rationale (measured): SECOP I `starts_with` count showed 2/5 hard 30s timeouts; stacking
    new calls against a saturated upstream only worsens queue depth. Fail fast instead.
    """

    __slots__ = ("_cooldown", "_fail_count", "_opened_at", "_probing", "_threshold")

    def __init__(self, threshold: int, cooldown_seconds: float) -> None:
        self._fail_count = 0
        self._opened_at: float | None = None
        self._probing = False
        self._threshold = threshold
        self._cooldown = cooldown_seconds

    @property
    def is_open(self) -> bool:
        return self._opened_at is not None

    def allow(self, now: float) -> bool:
        if self._opened_at is None:
            return True
        if not self._probing and now - self._opened_at >= self._cooldown:
            self._probing = True
            return True
        return False

    def on_success(self) -> None:
        self._probing = False
        self._fail_count = 0
        self._opened_at = None

    def on_failure(self, now: float) -> bool:
        self._fail_count += 1
        if self._probing or (self._fail_count >= self._threshold and self._opened_at is None):
            self._probing = False
            self._opened_at = now
            return True
        return False


class SocrataClient:
    def __init__(self) -> None:
        concurrency = settings.socrata.max_concurrent_requests
        self._request_semaphore = asyncio.Semaphore(concurrency)
        pool_size = max(concurrency, 10)
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(
                connect=settings.socrata.connect_timeout_seconds,
                read=settings.socrata.read_timeout_seconds,
                write=settings.socrata.write_timeout_seconds,
                pool=settings.socrata.pool_timeout_seconds,
            ),
            limits=httpx.Limits(max_keepalive_connections=pool_size, max_connections=pool_size * 2),
            headers={
                "User-Agent": "OpenSAI-Bot/3.0 (FastAPI)",
                "Accept": "application/json",
                "Accept-Encoding": "gzip, deflate",
                **({"X-App-Token": settings.socrata.app_token} if settings.socrata.app_token else {}),
            },
        )
        self._health_cache: dict[str, Any] = {}
        self._health_lock = asyncio.Lock()
        self._breakers: dict[str, _CircuitBreaker] = {}

    def _breaker_for(self, source_name: str) -> _CircuitBreaker:
        breaker = self._breakers.get(source_name)
        if breaker is None:
            breaker = _CircuitBreaker(
                threshold=settings.socrata.breaker_failure_threshold,
                cooldown_seconds=settings.socrata.breaker_cooldown_seconds,
            )
            self._breakers[source_name] = breaker
        return breaker

    async def close(self) -> None:
        await self._client.aclose()

    def build_request_timeout(self, remaining_seconds: float) -> httpx.Timeout:
        bounded = remaining_seconds
        return httpx.Timeout(
            connect=min(settings.socrata.connect_timeout_seconds, bounded),
            read=min(settings.socrata.read_timeout_seconds, bounded),
            write=min(settings.socrata.write_timeout_seconds, bounded),
            pool=min(settings.socrata.pool_timeout_seconds, bounded),
        )

    def compute_retry_delay(self, response: httpx.Response | None, attempt: int) -> float:
        if response is not None:
            retry_after = response.headers.get("Retry-After")
            if retry_after:
                try:
                    if retry_after.strip().isdigit():
                        return float(retry_after)
                    retry_date = parsedate_to_datetime(retry_after)
                    if retry_date.tzinfo is not None:
                        return max(0.0, (retry_date - datetime.now(UTC)).total_seconds())
                except (ValueError, TypeError, OverflowError):
                    pass
        backoff = settings.socrata.retry_base_seconds * (2**attempt)
        jitter = random.uniform(0, 0.3)
        return min(backoff + jitter, settings.socrata.max_retry_delay_seconds)

    async def check_health(self, deadline: float | None = None) -> tuple[bool, dict]:
        async with self._health_lock:
            cache = self._health_cache
            if not cache or time.monotonic() - cache["checked_at"] > settings.socrata.health_cache_seconds:
                sources = {**SOURCES, "SECOP_I_DIRECTO": DIRECT}
                results = await asyncio.gather(
                    *(self._probe(name, cfg, deadline) for name, cfg in sources.items())
                )
                cache.update(checked_at=time.monotonic(), details=dict(zip(sources, results, strict=True)))
            details = cache["details"]
            return all(d["ok"] for d in details.values()), details

    async def _probe(self, name, cfg, deadline):
        end = time.monotonic() + settings.socrata.health_timeout_seconds
        params = self._build_rows_params(cfg.cols, "true", 1)
        params.pop("$order")
        try:

            def minimum(rows):
                if len(rows) != 1 or not rows[0].get("row_id"):
                    raise InvalidPayload()

            data = await self.fetch(
                cfg.dataset_id, params, name + ":health", min(deadline or end, end), minimum
            )
            return {"ok": True, "modified": data.modified, "stale": data.stale}
        except SOURCE_ERRORS as exc:
            return {"ok": False, "reason": type(exc).__name__}

    async def soda_get(
        self,
        endpoint: str,
        params: dict[str, Any],
        source_name: str,
        deadline: float | None = None,
        validate: Callable | None = None,
    ) -> httpx.Response:
        now = time.monotonic()
        end = now + settings.socrata.request_max_wait_seconds
        if deadline is not None:
            end = min(end, deadline)
        if now >= end:
            raise RequestBudgetExceeded(source_name)
        breaker = self._breaker_for(source_name)
        probe = breaker.is_open
        if not breaker.allow(now):
            record_socrata_error(source_name, "circuit_open")
            record_breaker_event(source_name, "short_circuit")
            raise CircuitOpenError(source_name)
        if probe:
            record_breaker_event(source_name, "half_open_probe")
            end = min(end, now + settings.socrata.breaker_half_open_probe_timeout_seconds)

        # Una operación lógica cuenta una sola vez, incluso si tuvo reintentos.
        retries = 0 if probe or source_name.endswith(":health") else settings.socrata.max_retries
        charged = False
        succeeded = False
        try:
            async with asyncio.timeout(end - now):
                for attempt in range(retries + 1):
                    response = None
                    started = time.monotonic()
                    try:
                        async with self._request_semaphore:
                            available = end - time.monotonic()
                            if available <= 0:
                                raise RequestBudgetExceeded(source_name)
                            charged = True
                            response = await self._client.get(
                                endpoint, params=params, timeout=self.build_request_timeout(available)
                            )
                        status = response.status_code
                        record_socrata_request(
                            source_name, status, time.monotonic() - started, response.num_bytes_downloaded
                        )
                        if status == 200:
                            if validate:
                                validate(response)
                            if probe or not breaker.is_open:
                                breaker.on_success()
                            succeeded = True
                            return response
                        charged = status in settings.socrata.retryable_status_codes or status >= 500
                        if status not in settings.socrata.retryable_status_codes or attempt == retries:
                            record_socrata_error(source_name, "http_status")
                            raise httpx.HTTPStatusError(
                                f"Socrata HTTP {status}", request=response.request, response=response
                            )
                    except httpx.RequestError:
                        record_socrata_error(source_name, "transport")
                        if attempt == retries:
                            raise
                    delay = self.compute_retry_delay(response, attempt)
                    if (
                        delay > settings.socrata.retry_after_hard_cap_seconds
                        or delay >= end - time.monotonic() - 0.05
                    ):
                        raise RequestBudgetExceeded(source_name)
                    await asyncio.sleep(delay)
        except (TimeoutError, RequestBudgetExceeded) as exc:
            record_socrata_error(source_name, "budget")
            raise RequestBudgetExceeded(source_name) from exc
        except InvalidPayload:
            record_socrata_error(source_name, "invalid_payload")
            raise
        finally:
            # No dejar una sonda cancelada en vuelo ni penalizar la espera local.
            penalize = not succeeded and (probe or (charged and not breaker.is_open))
            if penalize and breaker.on_failure(time.monotonic()):
                record_breaker_event(source_name, "open")
        raise RuntimeError("No se ejecutó la consulta")

    async def fetch(
        self, dataset: str, params: dict, operation: str, deadline=None, check: Callable | None = None
    ) -> Batch:
        batch = Batch([])

        def validate(response):
            try:
                rows = response.json()
            except ValueError as exc:
                raise InvalidPayload() from exc
            if (
                not isinstance(rows, list)
                or len(rows) > params["$limit"]
                or any(
                    not isinstance(row, dict)
                    or not row
                    or any(isinstance(v, (dict, list)) for v in row.values())
                    for row in rows
                )
            ):
                raise InvalidPayload()
            if check:
                check(rows)
            batch.rows = rows
            batch.modified = response.headers.get("Last-Modified", "")
            batch.stale = response.headers.get("X-SODA2-Data-Out-Of-Date", "").lower() == "true"

        await self.soda_get(
            f"https://www.datos.gov.co/resource/{dataset}.json", params, operation, deadline, validate
        )
        return batch

    async def query_source_count(self, source_name, source_config, where_clause, deadline=None) -> int:
        def check(rows):
            if len(rows) != 1 or not re.fullmatch(r"[0-9]{1,18}", str(rows[0].get("total"))):
                raise InvalidPayload()

        params = {"$select": "count(*) as total", "$where": where_clause, "$limit": 1}
        data = await self.fetch(source_config.dataset_id, params, source_name + ":count", deadline, check)
        return int(data.rows[0]["total"])

    async def query_source_rows(
        self,
        source_name: str,
        source_config: SourceConfig,
        where_clause: str,
        limit: int,
        deadline=None,
        *,
        reverse=False,
    ) -> Batch:
        if limit <= 0:
            return Batch([])

        def check(rows):
            seen = set()
            previous = None
            for row in rows:
                key = row.get("row_id")
                date = row.get("fecha")
                if not isinstance(key, str) or not re.fullmatch(r"[\w.~-]{1,100}", key) or key in seen:
                    raise InvalidPayload()
                seen.add(key)
                if not isinstance(date, str) or not re.fullmatch(
                    r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?", date
                ):
                    raise InvalidPayload()
                try:
                    row["fecha"] = datetime.fromisoformat(date).isoformat(timespec="milliseconds")
                except ValueError as exc:
                    raise InvalidPayload() from exc
                if previous and row["fecha"] != previous and (row["fecha"] > previous) != reverse:
                    raise InvalidPayload()
                previous = row["fecha"]
                row["fuente"] = source_name

        params = self._build_rows_params(source_config.cols, where_clause, limit, reverse)
        return await self.fetch(source_config.dataset_id, params, source_name + ":rows", deadline, check)

    @staticmethod
    def _build_rows_params(col_map, where_clause, limit, reverse=False):
        direction = "ASC" if reverse else "DESC"
        fields = [f"{column} as {alias}" for alias, column in col_map.items()]
        return {
            "$select": ",".join([*fields, ":id as row_id"]),
            "$where": where_clause,
            "$limit": limit,
            "$order": f"{col_map['fecha']} {direction}, :id {direction}",
        }
