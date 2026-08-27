"""HTTP-клиент hh API: пейсинг, ретраи, валидация ответов.

`httpx.AsyncClient` инжектится снаружи — в тестах это тот же клиент с respx,
без единого сетевого вызова.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
import structlog
from pydantic import BaseModel, ValidationError
from tenacity import AsyncRetrying, RetryCallState, retry_if_exception_type, stop_after_attempt
from tenacity.wait import wait_base, wait_exponential_jitter

from kz_labor.common.timeutils import to_hh_param, utc_now
from kz_labor.errors import (
    IngestError,
    RateLimitedError,
    SchemaValidationError,
    SourceUnavailableError,
    TransientHTTPError,
)
from kz_labor.ingest.models import VacancyFull, VacancySearchResponse
from kz_labor.ingest.stats import RunStats
from kz_labor.ingest.window import Window

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

MAX_PER_PAGE = 100
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVER_ERROR = 500
HTTP_FORBIDDEN = 403
HTTP_BAD_REQUEST = 400

FORBIDDEN_HINT = (
    "hh закрыл эндпоинт для анонимных запросов (перед ним стоит DDoS-Guard). "
    "Справочники /areas и /professional_roles при этом отвечают. "
    "Нужен токен приложения hh — см. README."
)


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

    response: VacancySearchResponse
    raw: dict[str, Any]

    @property
    def raw_items(self) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = self.raw.get("items", [])
        return items


@dataclass(frozen=True, slots=True)
class DetailPage:
    """Карточка вакансии: модель для контракта, сырой payload для bronze."""

    vacancy: VacancyFull
    raw: dict[str, Any]


@dataclass(frozen=True, slots=True)
class Reference:
    """Справочник источника: чем дробить окно и что писать в dim-таблицы."""

    kind: str
    ids: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]


class HHClient:
    """Тонкая обёртка над hh API. Ничего не решает про данные — только достаёт."""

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
        self, window: Window, *, page: int = 0, per_page: int = MAX_PER_PAGE, default_area: str
    ) -> SearchPage:
        """GET /vacancies за окно. `date_to` эксклюзивен — см. `_search_params`."""
        params = self._search_params(window, page, per_page, default_area)
        payload = await self._get("/vacancies", params)
        return SearchPage(self._validate(VacancySearchResponse, payload, "/vacancies"), payload)

    async def vacancy(self, vacancy_id: str) -> DetailPage:
        """GET /vacancies/{id}: описание и key_skills есть только здесь."""
        path = f"/vacancies/{vacancy_id}"
        payload = await self._get(path, {})
        return DetailPage(self._validate(VacancyFull, payload, path), payload)

    async def professional_roles(self) -> Reference:
        """Плоский справочник ролей: id для дробления, строки для dim-таблицы."""
        payload = await self._get("/professional_roles", {})
        rows: list[dict[str, Any]] = []
        for category in payload.get("categories", []):
            for role in category.get("roles", []):
                rows.append(
                    {
                        **role,
                        "category_id": category.get("id"),
                        "category_name": category.get("name"),
                    }
                )
        return Reference("professional_role", tuple(str(row["id"]) for row in rows), tuple(rows))

    async def areas(self, root_id: str) -> Reference:
        """Регионы внутри области `root_id`. Дробим по прямым потомкам."""
        payload = await self._get(f"/areas/{root_id}", {})
        rows: list[dict[str, Any]] = []
        self._flatten_areas(payload, rows)
        children = tuple(str(child["id"]) for child in payload.get("areas", []))
        return Reference("area", children, tuple(rows))

    def _flatten_areas(self, node: Mapping[str, Any], acc: list[dict[str, Any]]) -> None:
        acc.append({key: value for key, value in node.items() if key != "areas"})
        for child in node.get("areas", []):
            self._flatten_areas(child, acc)

    def _search_params(
        self, window: Window, page: int, per_page: int, default_area: str
    ) -> dict[str, Any]:
        # Границы hh включают обе даты, а окна полуоткрытые [start, end):
        # без этой секунды вакансия на стыке попадёт в два соседних окна.
        params: dict[str, Any] = {
            "date_from": to_hh_param(window.start),
            "date_to": to_hh_param(window.end - timedelta(seconds=1)),
            "page": page,
            "per_page": per_page,
        }
        params["area"] = list(window.area_ids) if window.area_ids else [default_area]
        if window.role_ids:
            params["professional_role"] = list(window.role_ids)
        return params

    def _validate[T: BaseModel](self, model: type[T], payload: dict[str, Any], path: str) -> T:
        try:
            return model.model_validate(payload)
        except ValidationError as exc:
            raise SchemaValidationError("hh", path, str(exc)) from exc

    async def _get(self, path: str, params: Mapping[str, Any]) -> dict[str, Any]:
        retrying = AsyncRetrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=WaitRetryAfter(
                wait_exponential_jitter(initial=1.0, max=self._max_backoff), self._max_backoff
            ),
            retry=retry_if_exception_type((TransientHTTPError, httpx.TransportError)),
            before_sleep=self._on_retry,
            sleep=self._sleep,
            reraise=True,
        )
        try:
            payload: dict[str, Any] = await retrying(self._request_once, path, params)
        except (TransientHTTPError, httpx.TransportError) as exc:
            raise SourceUnavailableError(
                f"hh не ответил на {path} за {self._max_attempts} попыток: {exc}"
            ) from exc
        return payload

    def _on_retry(self, retry_state: RetryCallState) -> None:
        if self._stats is not None:
            self._stats.retries += 1
        outcome = retry_state.outcome
        log.warning(
            "hh.retry",
            attempt=retry_state.attempt_number,
            sleep=round(retry_state.next_action.sleep, 2) if retry_state.next_action else None,
            error=str(outcome.exception()) if outcome is not None else None,
        )

    async def _request_once(self, path: str, params: Mapping[str, Any]) -> dict[str, Any]:
        url = f"{self._base_url}{path}"
        async with self._limiter.slot():
            response = await self._http.get(url, params=dict(params), headers=self._headers)
        self._raise_for_status(response, url)
        body: dict[str, Any] = response.json()
        return body

    def _raise_for_status(self, response: httpx.Response, url: str) -> None:
        code = response.status_code
        if code < HTTP_BAD_REQUEST:
            return
        if self._stats is not None:
            self._stats.http_errors[code] += 1
        if code == HTTP_TOO_MANY_REQUESTS:
            raise RateLimitedError(url, parse_retry_after(response.headers.get("Retry-After")))
        if code >= HTTP_SERVER_ERROR:
            raise TransientHTTPError(code, url)
        if code == HTTP_FORBIDDEN:
            raise IngestError(f"{url} ответил 403. {FORBIDDEN_HINT}")
        # 400 повторять бессмысленно: обычно это параметры, нарушающие
        # лимит page * per_page <= 2000.
        raise IngestError(f"{url} ответил {code}: {response.text[:200]}")


def build_limiter(max_concurrency: int, min_interval: float) -> RateLimiter:
    """Фабрика — чтобы runner не импортировал детали пейсинга."""
    return RateLimiter(max_concurrency, min_interval)


def chunked(values: Sequence[str], size: int) -> list[Sequence[str]]:
    """Разбить последовательность на куски — пригодится для батчей деталей."""
    return [values[index : index + size] for index in range(0, len(values), size)]
