"""HTTP-клиент: пейсинг, ретраи и Retry-After. Все ответы — через respx."""

import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest
import respx

from kz_labor.common.timeutils import ALMATY
from kz_labor.errors import IngestError, SchemaValidationError, SourceUnavailableError
from kz_labor.ingest.client import HHClient, RateLimiter, parse_retry_after
from kz_labor.ingest.stats import RunStats
from kz_labor.ingest.window import Window
from tests.ingest.factories import BASE_URL, search_response, vacancy_item

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def stats() -> RunStats:
    return RunStats("run", datetime(2026, 8, 27, tzinfo=UTC).date(), started_at=datetime.now(UTC))


def make_window(hours: int = 24) -> Window:
    start = datetime(2026, 8, 27, tzinfo=ALMATY)
    return Window(start=start, end=start + timedelta(hours=hours))


def build_client(
    http: httpx.AsyncClient, stats: RunStats, sleeps: list[float], attempts: int = 4
) -> HHClient:
    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    return HHClient(
        http,
        base_url=BASE_URL,
        user_agent="kz-labor-tests/0.1",
        limiter=RateLimiter(max_concurrency=4, min_interval=0.0),
        max_attempts=attempts,
        max_backoff=30.0,
        stats=stats,
        sleep=record_sleep,
    )


@respx.mock
async def test_search_sends_user_agent_and_window_bounds(stats: RunStats):
    route = respx.get(f"{BASE_URL}/vacancies").mock(
        return_value=httpx.Response(200, json=search_response([vacancy_item("1")], found=1))
    )
    async with httpx.AsyncClient() as http:
        page = await build_client(http, stats, []).search(make_window(), default_area="40")

    request = route.calls.last.request
    assert request.headers["User-Agent"] == "kz-labor-tests/0.1"
    params = request.url.params
    assert params["date_from"] == "2026-08-27T00:00:00+0500"
    # Правая граница эксклюзивна: hh включает обе, окна полуоткрытые.
    assert params["date_to"] == "2026-08-27T23:59:59+0500"
    assert params["area"] == "40"
    assert page.response.found == 1
    assert page.raw_items[0]["id"] == "1"


@respx.mock
async def test_search_passes_role_and_area_filters(stats: RunStats):
    route = respx.get(f"{BASE_URL}/vacancies").mock(
        return_value=httpx.Response(200, json=search_response([], found=0))
    )
    window = Window(
        start=datetime(2026, 8, 27, tzinfo=ALMATY),
        end=datetime(2026, 8, 27, 1, tzinfo=ALMATY),
        role_ids=("10", "165"),
        area_ids=("159", "160"),
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, []).search(window, default_area="40")

    params = route.calls.last.request.url.params
    assert params.get_list("professional_role") == ["10", "165"]
    assert params.get_list("area") == ["159", "160"]


@respx.mock
async def test_retry_after_seconds_beats_exponential_backoff(stats: RunStats):
    sleeps: list[float] = []
    respx.get(f"{BASE_URL}/vacancies").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200, json=search_response([], found=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window(), default_area="40")

    assert sleeps == [7.0]
    assert stats.retries == 1
    assert stats.http_errors[429] == 1


@respx.mock
async def test_retry_after_http_date_is_understood(stats: RunStats):
    sleeps: list[float] = []
    when = datetime.now(UTC) + timedelta(seconds=12)
    respx.get(f"{BASE_URL}/vacancies").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": format_datetime(when)}),
            httpx.Response(200, json=search_response([], found=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window(), default_area="40")

    assert 10.0 <= sleeps[0] <= 12.0


@respx.mock
async def test_falls_back_to_exponential_without_header(stats: RunStats):
    sleeps: list[float] = []
    respx.get(f"{BASE_URL}/vacancies").mock(
        side_effect=[
            httpx.Response(500),
            httpx.Response(503),
            httpx.Response(200, json=search_response([], found=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window(), default_area="40")

    assert len(sleeps) == 2
    assert all(0 < delay <= 30.0 for delay in sleeps)
    assert stats.http_errors[500] == 1
    assert stats.http_errors[503] == 1


@respx.mock
async def test_retry_after_is_capped_by_max_backoff(stats: RunStats):
    sleeps: list[float] = []
    respx.get(f"{BASE_URL}/vacancies").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "3600"}),
            httpx.Response(200, json=search_response([], found=0)),
        ]
    )
    async with httpx.AsyncClient() as http:
        await build_client(http, stats, sleeps).search(make_window(), default_area="40")

    assert sleeps == [30.0]


@respx.mock
async def test_gives_up_after_max_attempts(stats: RunStats):
    respx.get(f"{BASE_URL}/vacancies").mock(return_value=httpx.Response(502))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [], attempts=3)
        with pytest.raises(SourceUnavailableError):
            await client.search(make_window(), default_area="40")

    assert stats.http_errors[502] == 3


@respx.mock
async def test_client_error_is_not_retried(stats: RunStats):
    route = respx.get(f"{BASE_URL}/vacancies").mock(return_value=httpx.Response(403))
    async with httpx.AsyncClient() as http:
        with pytest.raises(IngestError):
            await build_client(http, stats, []).search(make_window(), default_area="40")

    assert route.call_count == 1


@respx.mock
async def test_broken_schema_raises_named_error(stats: RunStats):
    broken = search_response([vacancy_item("1")], found=1)
    del broken["items"][0]["published_at"]
    respx.get(f"{BASE_URL}/vacancies").mock(return_value=httpx.Response(200, json=broken))
    async with httpx.AsyncClient() as http:
        with pytest.raises(SchemaValidationError, match="published_at"):
            await build_client(http, stats, []).search(make_window(), default_area="40")


@respx.mock
async def test_reference_dictionaries_are_flattened(
    stats: RunStats, roles_payload: dict[str, object], areas_payload: dict[str, object]
):
    respx.get(f"{BASE_URL}/professional_roles").mock(
        return_value=httpx.Response(200, json=roles_payload)
    )
    respx.get(f"{BASE_URL}/areas/40").mock(return_value=httpx.Response(200, json=areas_payload))
    async with httpx.AsyncClient() as http:
        client = build_client(http, stats, [])
        roles = await client.professional_roles()
        areas = await client.areas("40")

    assert roles.ids == ("10", "165")
    assert roles.rows[0]["category_name"] == "Информационные технологии"
    # Дробим по прямым потомкам, но в dim-таблицу едет и сам корень.
    assert areas.ids == ("159", "160")
    assert {row["id"] for row in areas.rows} == {"40", "159", "160"}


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
async def test_forbidden_explains_the_ddos_guard(stats: RunStats):
    respx.get(f"{BASE_URL}/vacancies").mock(return_value=httpx.Response(403))
    async with httpx.AsyncClient() as http:
        with pytest.raises(IngestError, match="DDoS-Guard"):
            await build_client(http, stats, []).search(make_window(), default_area="40")
