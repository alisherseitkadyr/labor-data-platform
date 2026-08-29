"""HTTP-клиент: пейсинг, ретраи, Retry-After и ошибки в теле. Всё через respx."""

import asyncio
from datetime import UTC, date, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
import respx

from labor_market.common.timeutils import SOURCE_TZ, day_bounds
from labor_market.errors import IngestError, SchemaValidationError, SourceUnavailableError
from labor_market.ingest.client import RateLimiter, TrudvsemClient, parse_retry_after
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import Window
from tests.ingest.factories import BASE_URL, error_response, response, vacancy

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def stats() -> RunStats:
    return RunStats("run", datetime(2026, 8, 27, tzinfo=UTC).date(), started_at=datetime.now(UTC))


def make_window(hours: int = 24, region_code: str | None = None) -> Window:
    start = datetime(2026, 8, 27, tzinfo=SOURCE_TZ)
    return Window(start=start, end=start + timedelta(hours=hours), region_code=region_code)


def build_client(
    http: httpx.AsyncClient, stats: RunStats, sleeps: list[float], attempts: int = 4
) -> TrudvsemClient:
    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    return TrudvsemClient(
        http,
        base_url=BASE_URL,
        user_agent="labor-market-tests/0.1",
        limiter=RateLimiter(max_concurrency=4, min_interval=0.0),
        max_attempts=attempts,
        max_backoff=30.0,
        stats=stats,
        sleep=record_sleep,
    )


@respx.mock
async def test_sends_user_agent_and_window_bounds(stats: RunStats):
    route = respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a")], total=1))
    )
    async with httpx.AsyncClient() as http:
        page = await build_client(http, stats, []).search(make_window())

    request = route.calls.last.request
    assert request.headers["User-Agent"] == "labor-market-tests/0.1"
    params = request.url.params
    # Окно суток по Москве в UTC: 00:00 MSK = 21:00 UTC предыдущего дня.
    assert params["modifiedFrom"] == "2026-08-26T21:00:00Z"
    # Правая граница сдвинута на секунду: у источника обе границы включительные.
    assert params["modifiedTo"] == "2026-08-27T20:59:59Z"
    assert params["limit"] == "100"
    assert params["offset"] == "0"
    # Без региона фильтр не отправляется вовсе — это запрос по всей стране.
    assert "region_code" not in params
    assert page.total == 1
    assert page.raw_vacancies[0]["id"] == "a"


@respx.mock
async def test_offset_is_a_page_number(stats: RunStats):
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=0)))
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, []).search(
            make_window(region_code="7700000000000"), offset=3
        )

    params = route.calls.last.request.url.params
    assert params["offset"] == "3"
    assert params["region_code"] == "7700000000000"


@respx.mock
async def test_body_status_500_is_retried_not_treated_as_success(stats: RunStats):
    """Главная ловушка источника: ошибка приходит как HTTP 200."""
    sleeps: list[float] = []
    route = respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(200, json=error_response("500")),
            httpx.Response(200, json=response([vacancy("a")], total=1)),
        ]
    )
    async with httpx.AsyncClient() as http:
        page = await build_client(http, stats, sleeps).search(make_window())

    assert route.call_count == 2
    assert stats.retries == 1
    # Ошибка учтена под тем кодом, который назвал источник, а не под 200.
    assert stats.http_errors[500] == 1
    assert page.total == 1


@respx.mock
async def test_body_status_500_gives_up_loudly(stats: RunStats):
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=error_response("500")))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [], attempts=3)
        with pytest.raises(SourceUnavailableError):
            await client.search(make_window())

    # Повтор ровно один: ошибка в теле, воспроизведённая дважды, детерминирована.
    assert stats.http_errors[500] == 2


@respx.mock
async def test_retry_after_seconds_beats_exponential_backoff(stats: RunStats):
    sleeps: list[float] = []
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200, json=response([], total=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window())

    assert sleeps == [7.0]
    assert stats.http_errors[429] == 1


@respx.mock
async def test_retry_after_http_date_is_understood(stats: RunStats):
    sleeps: list[float] = []
    when = datetime.now(UTC) + timedelta(seconds=12)
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": format_datetime(when)}),
            httpx.Response(200, json=response([], total=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window())

    assert 10.0 <= sleeps[0] <= 12.0


@respx.mock
async def test_falls_back_to_exponential_without_header(stats: RunStats):
    sleeps: list[float] = []
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(500),
            httpx.Response(503),
            httpx.Response(200, json=response([], total=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window())

    assert len(sleeps) == 2
    assert all(0 < delay <= 30.0 for delay in sleeps)


@respx.mock
async def test_retry_after_is_capped_by_max_backoff(stats: RunStats):
    sleeps: list[float] = []
    respx.get(BASE_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "3600"}),
            httpx.Response(200, json=response([], total=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window())

    assert sleeps == [30.0]


@respx.mock
async def test_client_error_is_not_retried(stats: RunStats):
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(400))
    async with httpx.AsyncClient() as http:
        with pytest.raises(IngestError):
            await build_client(http, stats, []).search(make_window())

    assert route.call_count == 1


@respx.mock
async def test_broken_schema_raises_named_error(stats: RunStats):
    broken = response([vacancy("a")], total=1)
    del broken["results"]["vacancies"][0]["vacancy"]["region"]
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=broken))
    async with httpx.AsyncClient() as http:
        with pytest.raises(SchemaValidationError, match="region"):
            await build_client(http, stats, []).search(make_window())


async def test_rate_limiter_keeps_minimum_interval():
    limiter = RateLimiter(max_concurrency=4, min_interval=0.05)
    loop = asyncio.get_running_loop()
    started = loop.time()
    for _ in range(3):
        async with limiter.slot():
            pass
    assert loop.time() - started >= 0.1


@pytest.mark.parametrize(
    ("header", "expected"),
    [("5", 5.0), ("0", 0.0), ("  12  ", 12.0), (None, None), ("завтра", None), ("", None)],
)
def test_parse_retry_after(header: str | None, expected: float | None):
    assert parse_retry_after(header) == expected


@respx.mock
async def test_adjacent_windows_never_request_the_same_second(stats: RunStats):
    """Ключевая защита от дубля на стыке: окна не должны перекрываться."""
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=0)))
    start = datetime(2026, 8, 27, tzinfo=SOURCE_TZ)
    middle = datetime(2026, 8, 27, 12, tzinfo=SOURCE_TZ)
    end = datetime(2026, 8, 28, tzinfo=SOURCE_TZ)

    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [])
        await client.search(Window(start, middle))
        await client.search(Window(middle, end))

    left, right = (call.request.url.params for call in route.calls)
    assert left["modifiedTo"] == "2026-08-27T08:59:59Z"
    assert right["modifiedFrom"] == "2026-08-27T09:00:00Z"
    # Между концом левого окна и началом правого ровно одна секунда — без нахлёста.
    assert left["modifiedTo"] < right["modifiedFrom"]


@respx.mock
async def test_day_partitions_do_not_overlap(stats: RunStats):
    """Сутки не должны захватывать полночь следующей партиции."""
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=0)))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [])
        for day in (date(2026, 8, 27), date(2026, 8, 28)):
            await client.search(Window(*day_bounds(day)))

    first, second = (call.request.url.params for call in route.calls)
    assert first["modifiedTo"] == "2026-08-27T20:59:59Z"
    assert second["modifiedFrom"] == "2026-08-27T21:00:00Z"


@respx.mock
async def test_body_error_is_retried_once_then_treated_as_deterministic(stats: RunStats):
    """Тот же status в ответ на повтор означает, что дальше пробовать бесполезно."""
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=error_response("500")))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [], attempts=5)
        with pytest.raises(SourceUnavailableError):
            await client.search(make_window())

    # Одна попытка плюс один повтор — вместо пяти.
    assert route.call_count == 2
    assert stats.retries == 1


@respx.mock
async def test_transient_http_error_still_uses_all_attempts(stats: RunStats):
    """Ограничение касается только ошибок в теле: 5xx по-прежнему повторяем."""
    route = respx.get(BASE_URL).mock(return_value=httpx.Response(503))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [], attempts=5)
        with pytest.raises(SourceUnavailableError):
            await client.search(make_window())

    assert route.call_count == 5
