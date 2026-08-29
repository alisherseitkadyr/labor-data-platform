"""HTTP-клиент trudvsem: пейсинг, ретраи, валидация ответов.

`httpx.AsyncClient` инжектится снаружи — в тестах это тот же клиент с respx,
без единого сетевого вызова.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
import structlog
from pydantic import BaseModel, ValidationError
from tenacity import AsyncRetrying, RetryCallState, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential_jitter

from labor_market.common.timeutils import to_api_param, utc_now
from labor_market.errors import (
    IngestError,
    RateLimitedError,
    SchemaValidationError,
    SourceReportedError,
    SourceUnavailableError,
    TransientHTTPError,
)
from labor_market.ingest.models import VacancyResponse
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import PAGE_LIMIT, Window

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

OK_STATUS = "200"
# Источник понимает секунды, поэтому шаг сдвига правой границы — секунда.
BOUND_EPSILON = timedelta(seconds=1)
# Ошибка в теле, повторённая дважды подряд, детерминирована: дальше пробовать нечего.
SOURCE_ERROR_ATTEMPTS = 2
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVER_ERROR = 500
HTTP_BAD_REQUEST = 400
UNKNOWN_STATUS = 599


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Retry-After — либо секунды, либо HTTP-дата (RFC 9110). Понимаем оба."""
    if value is None:
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        return max(float(raw), 0.0)
    except ValueError:
        pass
    try:
        moment = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max((moment - (now or utc_now())).total_seconds(), 0.0)


class WaitRetryAfter(wait_base):
    """Пауза по заголовку Retry-After, иначе — экспонента с джиттером.

    Встроенные wait-стратегии tenacity заголовок не читают: они ничего не знают
    об исключении. Поэтому решение принимается здесь, по RateLimitedError.
    """

    def __init__(self, fallback: wait_base, max_wait: float) -> None:
        self.fallback = fallback
        self.max_wait = max_wait

    def __call__(self, retry_state: RetryCallState) -> float:
        outcome = retry_state.outcome
        exc = outcome.exception() if outcome is not None else None
        if isinstance(exc, RateLimitedError) and exc.retry_after is not None:
            return min(max(exc.retry_after, 0.0), self.max_wait)
        return self.fallback(retry_state)


class RateLimiter:
    """Ограничение параллелизма плюс минимальный интервал между запросами."""

    def __init__(self, max_concurrency: int, min_interval: float) -> None:
        self._semaphore = asyncio.Semaphore(max(max_concurrency, 1))
        self._lock = asyncio.Lock()
        self._min_interval = max(min_interval, 0.0)
        self._next_allowed = 0.0

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        async with self._semaphore:
            if self._min_interval > 0:
                async with self._lock:
                    loop = asyncio.get_running_loop()
                    delay = self._next_allowed - loop.time()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    self._next_allowed = loop.time() + self._min_interval
            yield


@dataclass(frozen=True, slots=True)
class SearchPage:
    """Разобранная страница выдачи плюс сырой ответ — bronze хранит именно его."""

    response: VacancyResponse
    raw: dict[str, Any]

    @property
    def total(self) -> int:
        return self.response.meta.total

    @property
    def raw_vacancies(self) -> list[dict[str, Any]]:
        """Сырые вакансии без обёртки `{"vacancy": ...}`."""
        entries = self.raw.get("results", {}).get("vacancies") or []
        return [entry["vacancy"] for entry in entries if "vacancy" in entry]


class TrudvsemClient:
    """Тонкая обёртка над open data API. Ничего не решает про данные — только достаёт."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        *,
        base_url: str,
        user_agent: str,
        limiter: RateLimiter,
        max_attempts: int,
        max_backoff: float = 60.0,
        stats: RunStats | None = None,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._http = http
        self._base_url = base_url.rstrip("/")
        self._headers = {"User-Agent": user_agent, "Accept": "application/json"}
        self._limiter = limiter
        self._max_attempts = max_attempts
        self._max_backoff = max_backoff
        self._stats = stats
        # Инжектится в тестах: пауза записывается вместо реального ожидания.
        self._sleep = sleep or asyncio.sleep

    async def search(
        self, window: Window, *, offset: int = 0, limit: int = PAGE_LIMIT
    ) -> SearchPage:
        """GET /vacancies за окно. `offset` — номер страницы, не смещение записей."""
        payload = await self._get(self._search_params(window, offset, limit))
        return SearchPage(self._validate(VacancyResponse, payload, self._base_url), payload)

    def _search_params(self, window: Window, offset: int, limit: int) -> dict[str, Any]:
        # Обе границы у источника ВКЛЮЧИТЕЛЬНЫЕ: запрос [T, T] возвращает записи,
        # изменённые ровно в T (проверено живыми запросами). Окна у нас
        # полуоткрытые [start, end), поэтому правую границу сдвигаем на секунду
        # назад — иначе запись на стыке попадает и в это окно, и в следующее,
        # а на стыке суток ещё и в две разные партиции, где дедуп её не поймает.
        params: dict[str, Any] = {
            "limit": limit,
            "offset": offset,
            "modifiedFrom": to_api_param(window.start),
            "modifiedTo": to_api_param(window.end - BOUND_EPSILON),
        }
        if window.region_code is not None:
            # Ровно одно значение: повтор параметра даёт status 500,
            # перечисление через запятую — тихий total=0.
            params["region_code"] = window.region_code
        return params

    def _validate[T: BaseModel](self, model: type[T], payload: dict[str, Any], path: str) -> T:
        try:
            return model.model_validate(payload)
        except ValidationError as exc:
            raise SchemaValidationError("trudvsem", path, str(exc)) from exc

    async def _get(self, params: Mapping[str, Any]) -> dict[str, Any]:
        retrying = AsyncRetrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=WaitRetryAfter(
                wait_exponential_jitter(initial=1.0, max=self._max_backoff), self._max_backoff
            ),
            retry=self._should_retry,
            before_sleep=self._on_retry,
            sleep=self._sleep,
            reraise=True,
        )
        try:
            payload: dict[str, Any] = await retrying(self._request_once, params)
        except (TransientHTTPError, httpx.TransportError) as exc:
            raise SourceUnavailableError(
                f"trudvsem не ответил за {self._max_attempts} попыток: {exc}"
            ) from exc
        return payload

    def _should_retry(self, retry_state: RetryCallState) -> bool:
        """Транспорт и 5xx повторяем до упора, ошибку в теле — ровно один раз.

        `status` в теле источник отдаёт и на временный сбой, и на заведомо
        неверный запрос (например, offset за потолком). Различить их можно
        только повтором: если второй ответ такой же, ошибка детерминированная
        и остальные попытки только жгут время.
        """
        outcome = retry_state.outcome
        exc = outcome.exception() if outcome is not None else None
        if isinstance(exc, SourceReportedError):
            return retry_state.attempt_number < SOURCE_ERROR_ATTEMPTS
        return isinstance(exc, TransientHTTPError | httpx.TransportError)

    def _on_retry(self, retry_state: RetryCallState) -> None:
        if self._stats is not None:
            self._stats.retries += 1
        outcome = retry_state.outcome
        log.warning(
            "trudvsem.retry",
            attempt=retry_state.attempt_number,
            sleep=round(retry_state.next_action.sleep, 2) if retry_state.next_action else None,
            error=str(outcome.exception()) if outcome is not None else None,
        )

    async def _request_once(self, params: Mapping[str, Any]) -> dict[str, Any]:
        async with self._limiter.slot():
            response = await self._http.get(
                self._base_url, params=dict(params), headers=self._headers
            )
        self._raise_for_status(response)
        body: dict[str, Any] = response.json()
        self._raise_for_body(body)
        return body

    def _raise_for_status(self, response: httpx.Response) -> None:
        code = response.status_code
        if code < HTTP_BAD_REQUEST:
            return
        self._count_error(code)
        if code == HTTP_TOO_MANY_REQUESTS:
            raise RateLimitedError(
                self._base_url, parse_retry_after(response.headers.get("Retry-After"))
            )
        if code >= HTTP_SERVER_ERROR:
            raise TransientHTTPError(code, self._base_url)
        raise IngestError(f"{self._base_url} ответил {code}: {response.text[:200]}")

    def _raise_for_body(self, body: Mapping[str, Any]) -> None:
        """Источник сообщает об ошибке телом при HTTP 200.

        Без этой проверки `offset` за потолком выдачи выглядит как успешный
        пустой ответ, и пайплайн молча теряет данные.
        """
        status = str(body.get("status", ""))
        if status == OK_STATUS:
            return
        self._count_error(int(status) if status.isdigit() else UNKNOWN_STATUS)
        raise SourceReportedError(self._base_url, status)

    def _count_error(self, code: int) -> None:
        if self._stats is not None:
            self._stats.http_errors[code] += 1
