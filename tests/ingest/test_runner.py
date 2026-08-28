"""Прогон целиком: окна, дедуп, метаданные, идемпотентность. Сети нет."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from labor_market.config import IngestConfig
from labor_market.errors import IngestError
from labor_market.ingest.client import RateLimiter, TrudvsemClient
from labor_market.ingest.regions import RegionRef
from labor_market.ingest.runner import (
    DATASET_REFERENCE,
    DATASET_VACANCIES,
    RecordMeta,
    bootstrap_regions,
    build_record,
    ingest_day,
)
from labor_market.ingest.window import Action, Window
from labor_market.ingest.writer import JsonLinesWriter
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


def writers(tmp_path: Path, run_id: str = "run-1", day: date = DAY) -> Any:
    return lambda dataset: JsonLinesWriter(tmp_path, dataset, day.isoformat(), run_id)


def read_dataset(root: Path, dataset: str, day: date = DAY) -> list[dict[str, Any]]:
    files = sorted((root / dataset / f"dt={day.isoformat()}").glob("part-*.jsonl"))
    return [json.loads(line) for file in files for line in file.read_text().splitlines()]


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
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (2, ["a", "b"])))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(tmp_path),
            config=config,
            regions=regions,
            now=NOW,
        )

    vacancies = read_dataset(tmp_path, DATASET_VACANCIES)
    reference = read_dataset(tmp_path, DATASET_REFERENCE)

    assert stats.records_written == 2
    assert len(vacancies) == 2
    # Справочник едет из seed-файла, а не из API.
    assert [row["region_code"] for row in reference] == [r.region_code for r in regions]
    assert {row["_reference_kind"] for row in reference} == {"region"}

    record = vacancies[0]
    assert record["_source"] == "trudvsem"
    assert record["_source_id"] == "a"
    assert record["_ingestion_date"] == "2026-08-27"
    assert record["_observed_date"] == "2026-08-27"
    assert record["_is_backfill"] is False
    assert record["_source_url"] == "https://trudvsem.ru/vacancy/card/a"
    # Ключи с дефисами сохранены как у источника.
    assert record["job-name"].startswith("Инженер-технолог")
    raw = json.loads(record["_raw"])
    assert raw["id"] == "a"
    assert not any(key.startswith("_") for key in raw)


@respx.mock
async def test_backfill_separates_modified_from_observed(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    past = date(2026, 8, 20)
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (1, ["a"])))
    async with httpx.AsyncClient() as http:
        await ingest_day(
            past,
            client=make_client(http, config),
            writer_factory=writers(tmp_path, day=past),
            config=config,
            regions=regions,
            now=NOW,
        )

    record = read_dataset(tmp_path, DATASET_VACANCIES, past)[0]
    assert record["date_modify"] == "2026-08-27T10:00:00+03:00"
    assert record["_ingestion_date"] == "2026-08-20"
    assert record["_observed_date"] == "2026-08-27"
    assert record["_is_backfill"] is True


@respx.mock
async def test_fans_out_by_region_then_deduplicates(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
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
            writer_factory=writers(tmp_path),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.splits[Action.SPLIT_REGION] == 1
    assert stats.windows_processed == len(regions)
    assert stats.records_fetched == 2 * len(regions)
    assert stats.records_written == 2
    assert stats.duplicates == 2 * (len(regions) - 1)
    assert len(read_dataset(tmp_path, DATASET_VACANCIES)) == 2


@respx.mock
async def test_paginates_by_offset_up_to_the_ceiling(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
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
            writer_factory=writers(tmp_path),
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
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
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
            writer_factory=writers(tmp_path),
            config=config,
            regions=regions,
            now=NOW,
        )

    # total зафиксирован на первом запросе: страниц по-прежнему три, а не девять.
    assert stats.pages_fetched == 3
    assert stats.total_drift == 2


@respx.mock
async def test_region_outside_seed_is_reported_as_loss(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    def reply(params: httpx.QueryParams) -> tuple[int, list[str]]:
        if "region_code" not in params:
            return 30_000, []
        # Сумма по регионам меньше глобального total — значит есть регион вне seed.
        return 100, ["a"]

    respx.get(BASE_URL).mock(side_effect=handler(reply))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(tmp_path),
            config=config,
            regions=regions,
            now=NOW,
        )

    assert stats.estimated_loss == 30_000 - 100 * len(regions)
    assert any("регионы вне справочника" in window for window in stats.lost_windows)


@respx.mock
async def test_reports_loss_when_an_hour_still_overflows(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (30_000, ["a"])))
    deep = replace(config, max_depth=12)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, deep),
            writer_factory=writers(tmp_path),
            config=deep,
            regions=regions,
            now=NOW,
        )

    assert stats.lost_windows
    assert stats.estimated_loss > 0
    assert stats.records_written > 0


@respx.mock
async def test_second_run_does_not_double_rows(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (2, ["a", "b"])))
    async with httpx.AsyncClient() as http:
        client = make_client(http, config)
        for run_id in ("run-1", "run-2"):
            await ingest_day(
                DAY,
                client=client,
                writer_factory=writers(tmp_path, run_id),
                config=config,
                regions=regions,
                now=NOW,
            )

    # Инвариант 1: повторный прогон за ту же дату не удваивает строки.
    assert len(read_dataset(tmp_path, DATASET_VACANCIES)) == 2
    assert len(list((tmp_path / DATASET_VACANCIES / f"dt={DAY.isoformat()}").glob("*.jsonl"))) == 1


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
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
):
    """Упавший прогон не должен подменять вчерашние данные рваными сегодняшними."""
    respx.get(BASE_URL).mock(side_effect=handler(lambda _: (1, ["a"])))
    async with httpx.AsyncClient() as http:
        await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=writers(tmp_path, "run-1"),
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
                writer_factory=writers(tmp_path, "run-2"),
                config=config,
                regions=regions,
                now=NOW,
            )

    partition = tmp_path / DATASET_VACANCIES / f"dt={DAY.isoformat()}"
    assert [path.name for path in partition.glob("*.jsonl")] == ["part-run-1.jsonl"]
    assert list(partition.glob(".*.tmp")) == []
    assert len(read_dataset(tmp_path, DATASET_VACANCIES)) == 1


@respx.mock
async def test_run_timeout_is_reported_not_traced(
    tmp_path: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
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
                writer_factory=writers(tmp_path),
                config=impatient,
                regions=regions,
                now=NOW,
            )

    assert list((tmp_path / DATASET_VACANCIES).glob("**/*.jsonl")) == []
