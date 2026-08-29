"""Прогон целиком: окна, дедуп, метаданные, идемпотентность. Сети нет."""

import asyncio
import io
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from typing import Any

import httpx
import pyarrow.parquet as pq
import pytest
import respx

from labor_market.bronze.records import RecordMeta, build_record
from labor_market.bronze.writer import ParquetPartitionWriter
from labor_market.cli import BRONZE_DATASETS
from labor_market.config import IngestConfig
from labor_market.errors import IngestError, PartitionCommitError, SourceUnavailableError
from labor_market.ingest.client import RateLimiter, TrudvsemClient
from labor_market.ingest.regions import RegionRef
from labor_market.ingest.runner import (
    DATASET_REFERENCE,
    DATASET_VACANCIES,
    bootstrap_regions,
    ingest_day,
)
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import Action, Window
from labor_market.storage.partition import PartitionLayout, PartitionPublisher
from tests.fakes import FakeObjectStore
from tests.ingest.factories import BASE_URL, response, vacancy

pytestmark = pytest.mark.anyio

DAY = date(2026, 8, 27)
NOW = datetime(2026, 8, 27, 9, 0, tzinfo=UTC)  # 12:00 по Москве


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def config() -> IngestConfig:
    return IngestConfig(
        base_url=BASE_URL,
        user_agent="labor-market-tests/0.1",
        requests_per_second=0.0,
        max_concurrency=4,
        max_depth=8,
    )


def make_client(http: httpx.AsyncClient, config: IngestConfig) -> TrudvsemClient:
    return TrudvsemClient(
        http,
        base_url=config.base_url,
        user_agent=config.user_agent,
        limiter=RateLimiter(config.max_concurrency, config.min_interval),
        max_attempts=2,
    )


@pytest.fixture
def store() -> FakeObjectStore:
    return FakeObjectStore()


def writers(store: FakeObjectStore, run_id: str = "run-1", day: date = DAY) -> Any:
    """Настоящий Parquet-writer поверх in-memory хранилища: сети и диска нет."""
    layout = PartitionLayout()

    def factory(dataset: str) -> ParquetPartitionWriter:
        bronze = BRONZE_DATASETS[dataset]
        publisher = PartitionPublisher(
            store,
            dataset=bronze.name,
            day=day,
            run_id=run_id,
            source=bronze.source,
            layout=layout,
        )
        return ParquetPartitionWriter(bronze, publisher)

    return factory


def prefix(dataset: str, day: date = DAY) -> str:
    return PartitionLayout().target_prefix(BRONZE_DATASETS[dataset].name, day)


def parts(store: FakeObjectStore, dataset: str, day: date = DAY) -> list[str]:
    return [key for key in store.keys(prefix(dataset, day)) if key.endswith(".parquet")]


def read_dataset(store: FakeObjectStore, dataset: str, day: date = DAY) -> list[dict[str, Any]]:
    return [
        row
        for key in parts(store, dataset, day)
        for row in pq.read_table(io.BytesIO(store.objects[key])).to_pylist()
    ]


def handler(reply: Any) -> Any:
    """Мини-trudvsem: `reply(params) -> (total, ids)`."""

    def route(request: httpx.Request) -> httpx.Response:
        total, ids = reply(request.url.params)
        region = request.url.params.get("region_code", "7700000000000")
        return httpx.Response(
            200, json=response([vacancy(item, region) for item in ids], total=total)
        )

    return route


@respx.mock
async def test_writes_two_datasets_with_metadata(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (2, ["a", "b"])))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    vacancies = read_dataset(store, DATASET_VACANCIES)
    reference = read_dataset(store, DATASET_REFERENCE)

    assert stats.records_written == 2
    assert len(vacancies) == 2
    # Справочник едет из seed-файла, а не из API.
    assert [row["region_code"] for row in reference] == [r.region_code for r in regions]
    assert {row["reference_kind"] for row in reference} == {"region"}

    record = vacancies[0]
    assert record["_source"] == "trudvsem"
    assert record["_source_id"] == "a"
    assert record["_ingestion_date"] == DAY
    assert record["_observed_date"] == DAY
    assert record["_is_backfill"] is False
    assert record["_source_url"] == "https://trudvsem.ru/vacancy/card/a"
    assert record["job_name"].startswith("Инженер-технолог")
    raw = json.loads(record["_raw"])
    # В колонках имена нормализованы, в `_raw` ключи с дефисами как у источника.
    assert raw["job-name"] == record["job_name"]
    assert raw["id"] == "a"
    assert not any(key.startswith("_") for key in raw)


@respx.mock
async def test_backfill_separates_modified_from_observed(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    past = date(2026, 8, 20)
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (1, ["a"])))
    async with httpx.AsyncClient() as http:
        await ingest_day(
            past,
            client=make_client(http, config),
            writer_factory=writers(store, day=past),
            config=config,
            regions=regions,
            now=NOW,
        )

    record = read_dataset(store, DATASET_VACANCIES, past)[0]
    assert record["date_modify"] == datetime(2026, 8, 27, 7, 0, tzinfo=UTC)
    assert record["_ingestion_date"] == past
    assert record["_observed_date"] == DAY
    assert record["_is_backfill"] is True


@respx.mock
async def test_fans_out_by_region_then_deduplicates(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    def reply(params: httpx.QueryParams) -> tuple[int, list[str]]:
        if "region_code" not in params:
            return 30_000, []  # страна целиком не влезает в потолок
        return 2, ["a", "b"]  # одни и те же id во всех регионах

    respx.get(BASE_URL).mock(side_effect=handler(reply))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.splits[Action.SPLIT_REGION] == 1
    assert stats.windows_processed == len(regions)
    assert stats.records_fetched == 2 * len(regions)
    assert stats.records_written == 2
    # Дубли между окнами: одна и та же вакансия пришла из разных регионов.
    assert stats.duplicates_across_windows == 2 * (len(regions) - 1)
    assert stats.duplicates_within_window == 0
    assert len(read_dataset(store, DATASET_VACANCIES)) == 2


@respx.mock
async def test_paginates_by_offset_up_to_the_ceiling(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    seen_offsets: list[str] = []

    def route(request: httpx.Request) -> httpx.Response:
        offset = request.url.params["offset"]
        seen_offsets.append(offset)
        page = int(offset)
        ids = [f"{page}-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=250))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    # 250 записей — три страницы: offset 0, 1, 2.
    assert seen_offsets == ["0", "1", "2"]
    assert stats.pages_fetched == 3
    assert stats.records_written == 300


@respx.mock
async def test_total_drift_is_counted_but_does_not_change_the_plan(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    totals = iter([250, 900, 900])

    def route(request: httpx.Request) -> httpx.Response:
        ids = [f"{request.url.params['offset']}-{index}" for index in range(100)]
        return httpx.Response(
            200, json=response([vacancy(item) for item in ids], total=next(totals))
        )

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    # total зафиксирован на первом запросе: страниц по-прежнему три, а не девять.
    assert stats.pages_fetched == 3
    assert stats.total_drift == 2


@respx.mock
async def test_region_outside_seed_is_reported_as_loss(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    def reply(params: httpx.QueryParams) -> tuple[int, list[str]]:
        if "region_code" not in params:
            return 30_000, []
        # Сумма по регионам меньше глобального total — значит есть регион вне seed.
        # Записи отдаём ровно по total, чтобы недобор не подмешивался в потери.
        code = params["region_code"]
        return 100, [f"{code}-{index}" for index in range(100)]

    respx.get(BASE_URL).mock(side_effect=handler(reply))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.estimated_loss == 30_000 - 100 * len(regions)
    assert any("регионы вне справочника" in window for window in stats.lost_windows)


@respx.mock
async def test_reports_loss_when_an_hour_still_overflows(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (30_000, ["a"])))
    deep = replace(config, max_depth=12)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, deep),
            writer_factory=writers(store),
            config=deep,
            regions=regions,
            now=NOW,
        )

    assert stats.lost_windows
    assert stats.estimated_loss > 0
    assert stats.records_written > 0


@respx.mock
async def test_second_run_does_not_double_rows(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (2, ["a", "b"])))
    async with httpx.AsyncClient() as http:
        client = make_client(http, config)
        for run_id in ("run-1", "run-2"):
            await ingest_day(
                DAY,
                client=client,
                writer_factory=writers(store, run_id),
                config=config,
                regions=regions,
                now=NOW,
            )

    # Инвариант 1: повторный прогон за ту же дату не удваивает строки.
    assert len(read_dataset(store, DATASET_VACANCIES)) == 2
    assert len(parts(store, DATASET_VACANCIES)) == 1


def test_build_record_keeps_business_fields_untouched():
    meta = RecordMeta(
        source="trudvsem",
        run_id="run-1",
        ingested_at=NOW,
        ingestion_date=DAY,
        observed_date=DAY,
        is_backfill=False,
    )
    payload = vacancy("a")
    record = build_record(payload, source_id="a", source_url="https://x", meta=meta)

    assert record["job-name"] == payload["job-name"]
    assert record["salary"] == "от 90000"
    assert record["salary_min"] == 90000
    assert record["_ingested_at"] == "2026-08-27T09:00:00+00:00"
    assert json.loads(record["_raw"]) == payload


@respx.mock
async def test_bootstrap_keeps_only_codes_the_source_confirms(config: IngestConfig):
    known = {"7700000000000": "Город Москва", "5500000000000": "Омская область"}

    def route(request: httpx.Request) -> httpx.Response:
        code = request.url.params["region_code"]
        if code not in known:
            # Несуществующий код источник не отвергает — он отдаёт пустой total.
            return httpx.Response(200, json=response([], total=0))
        item = vacancy("a", code)
        item["region"]["name"] = known[code]
        return httpx.Response(200, json=response([item], total=5))

    respx.get(BASE_URL).mock(side_effect=route)
    window = Window(datetime(2026, 8, 1, tzinfo=UTC), datetime(2026, 8, 28, tzinfo=UTC))
    async with httpx.AsyncClient() as http:
        found = await bootstrap_regions(
            make_client(http, config),
            window,
            candidates=("7700000000000", "5500000000000", "9800000000000"),
        )

    assert found == known


@respx.mock
async def test_failed_run_keeps_the_previous_partition(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Упавший прогон не должен подменять вчерашние данные рваными сегодняшними."""
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (1, ["a"])))
    async with httpx.AsyncClient() as http:
        await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store, "run-1"),
            config=config,
            regions=regions,
            now=NOW,
        )

        # Второй прогон падает на первой же странице.
        respx.get(BASE_URL).mock(return_value=httpx.Response(400))
        with pytest.raises(IngestError):
            await ingest_day(
                DAY,
                client=make_client(http, config),
                writer_factory=writers(store, "run-2"),
                config=config,
                regions=regions,
                now=NOW,
            )

    marker = json.loads(store.objects[prefix(DATASET_VACANCIES) + "_SUCCESS"])
    assert marker["run_id"] == "run-1"
    # Упавший прогон не оставил ни новой партиции, ни мусора в _tmp.
    assert store.keys("_tmp/") == []
    assert len(read_dataset(store, DATASET_VACANCIES)) == 1


@respx.mock
async def test_run_timeout_is_reported_not_traced(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    async def slow(_: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.5)
        return httpx.Response(200, json=response([vacancy("a")], total=1))

    respx.get(BASE_URL).mock(side_effect=slow)
    impatient = replace(config, run_timeout=0.05)
    async with httpx.AsyncClient() as http:
        with pytest.raises(IngestError, match="не уложился"):
            await ingest_day(
                DAY,
                client=make_client(http, impatient),
                writer_factory=writers(store),
                config=impatient,
                regions=regions,
                now=NOW,
            )

    assert store.keys("bronze/") == []


@respx.mock
async def test_undercount_against_fixed_total_is_reported_as_loss(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Источник обещал 250, отдал 150 — сто строк потеряно молча, если не сверять."""

    def route(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        # Третья страница пустая, хотя total обещает три полные.
        ids = [] if offset == 2 else [f"{offset}-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=250))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.records_written == 200
    assert stats.estimated_loss == 50
    assert any("недобор" in window for window in stats.lost_windows)


@respx.mock
async def test_overcount_against_fixed_total_gets_its_own_counter(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Источник отдал больше, чем обещал: данные не теряются, но индекс плывёт."""

    def route(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        ids = [f"{offset}-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=150))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    # Две страницы по 100 при обещанных 150.
    assert stats.records_over_total == 50
    assert stats.estimated_loss == 0
    assert stats.lost_windows == []


@respx.mock
async def test_duplicate_inside_one_window_is_counted_separately(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Сдвиг индекса между страницами одного окна — не то же, что перекрытие окон."""

    def route(_: httpx.Request) -> httpx.Response:
        # Обе страницы отдают одни и те же id.
        ids = [f"dup-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=200))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.duplicates_within_window == 100
    assert stats.duplicates_across_windows == 0
    assert stats.records_written == 100
    assert stats.estimated_loss == 100


@respx.mock
async def test_empty_result_with_nonzero_total_fails_the_run(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Пустой ответ при непустом источнике — сбой, а не пустой день."""
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (500, [])))
    async with httpx.AsyncClient() as http:
        with pytest.raises(SourceUnavailableError, match="не отдал ни одной"):
            await ingest_day(
                DAY,
                client=make_client(http, config),
                writer_factory=writers(store),
                config=config,
                regions=regions,
                now=NOW,
            )

    # Партиция не опубликована — старые данные, если они были, остались на месте.
    assert store.keys("bronze/") == []


@respx.mock
async def test_genuinely_empty_day_is_not_an_error(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """total=0 — это законный пустой день, падать не на чем."""
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (0, [])))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.records_written == 0


@respx.mock
async def test_region_total_drift_is_not_reported_as_loss(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Сумма по регионам больше глобальной — дрейф источника, а не пропущенный регион."""

    def reply(params: httpx.QueryParams) -> tuple[int, list[str]]:
        if "region_code" not in params:
            return 10_001, []  # чуть выше потолка, чтобы окно разделилось по регионам
        code = params["region_code"]
        return 3_400, [f"{code}-{index}" for index in range(100)]

    respx.get(BASE_URL).mock(side_effect=handler(reply))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    # 3 региона по 3400 против глобальных 10 001: сумма больше — это дрейф total,
    # а не пропущенный регион. Фантомной записи о потере быть не должно.
    assert not any("вне справочника" in window for window in stats.lost_windows)


@respx.mock
async def test_pages_of_one_window_are_fetched_in_parallel(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """RateLimit наконец работает: страницы одного окна идут одновременно."""
    in_flight = 0
    peak = 0

    async def route(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        offset = int(request.url.params["offset"])
        ids = [f"{offset}-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=500))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert peak > 1
    assert stats.pages_fetched == 5
    assert stats.records_written == 500


@respx.mock
async def test_pages_are_written_in_offset_order(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Порядок в файле не должен зависеть от того, кто ответил первым."""

    async def route(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        # Поздние страницы отвечают быстрее ранних.
        await asyncio.sleep(0.05 - offset * 0.01)
        return httpx.Response(200, json=response([vacancy(f"p{offset}")], total=400))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(store),
            config=config,
            regions=regions,
            now=NOW,
        )

    written = [record["_source_id"] for record in read_dataset(store, DATASET_VACANCIES)]
    assert written == ["p0", "p1", "p2", "p3"]


@respx.mock
async def test_failing_page_does_not_orphan_sibling_requests(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Падение одной страницы не должно оставлять соседние задачи без присмотра."""

    async def route(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        await asyncio.sleep(0.01)
        if offset == 2:
            return httpx.Response(400)
        ids = [f"{offset}-{index}" for index in range(100)]
        return httpx.Response(200, json=response([vacancy(item) for item in ids], total=500))

    respx.get(BASE_URL).mock(side_effect=route)
    async with httpx.AsyncClient() as http:
        with pytest.raises(IngestError):
            await ingest_day(
                DAY,
                client=make_client(http, config),
                writer_factory=writers(store),
                config=config,
                regions=regions,
                now=NOW,
            )

    assert store.keys("bronze/") == []


@respx.mock
async def test_failed_publish_does_not_leave_staging_of_other_datasets(
    store: FakeObjectStore, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Публикация одного датасета сорвалась — второй не оставляет мусор в _tmp."""
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (1, ["a"])))
    store.fail_on("copy")
    async with httpx.AsyncClient() as http:
        with pytest.raises(PartitionCommitError):
            await ingest_day(
                DAY,
                client=make_client(http, config),
                writer_factory=writers(store),
                config=config,
                regions=regions,
                now=NOW,
            )

    # Стейджинг упавшего датасета остаётся намеренно: по нему доигрывается
    # повторный прогон. Стейджинг остальных убран — их данные уже неактуальны.
    assert store.keys("_tmp/trudvsem_vacancies/") != []
    assert store.keys("_tmp/trudvsem_regions/") == []
    assert not any(key.endswith("_SUCCESS") for key in store.keys("bronze/"))


def test_loss_label_carries_both_numbers():
    """По метке должно быть видно масштаб недобора, а не только заявленный total."""
    stats = RunStats("run-1", DAY, started_at=NOW)
    stats.record_loss("окно недобор", 1773, 1770)

    assert stats.lost_windows == ["окно недобор found=1773 got=1770"]
    assert stats.estimated_loss == 3
