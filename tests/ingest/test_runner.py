"""Прогон целиком: окна, дедуп, метаданные, идемпотентность. Сети нет."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from kz_labor.config import IngestConfig
from kz_labor.ingest.client import HHClient, RateLimiter
from kz_labor.ingest.runner import (
    DATASET_DETAILS,
    DATASET_REFERENCE,
    DATASET_VACANCIES,
    RecordMeta,
    build_record,
    ingest_day,
)
from kz_labor.ingest.window import Action
from kz_labor.ingest.writer import JsonLinesWriter
from tests.ingest.factories import search_response, vacancy_detail, vacancy_item

pytestmark = pytest.mark.anyio

DAY = date(2026, 8, 27)
NOW = datetime(2026, 8, 27, 5, 0, tzinfo=UTC)  # 10:00 по Алматы


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def config() -> IngestConfig:
    return IngestConfig(
        user_agent="kz-labor-tests/0.1", requests_per_second=0.0, max_concurrency=4, max_depth=6
    )


def make_client(http: httpx.AsyncClient, config: IngestConfig) -> HHClient:
    return HHClient(
        http,
        base_url=config.base_url,
        user_agent=config.user_agent,
        limiter=RateLimiter(config.max_concurrency, config.min_interval),
        max_attempts=2,
    )


def read_dataset(root: Path, dataset: str, day: date = DAY) -> list[dict[str, Any]]:
    files = sorted((root / dataset / f"dt={day.isoformat()}").glob("part-*.jsonl"))
    return [json.loads(line) for file in files for line in file.read_text().splitlines()]


def router(roles_payload: dict[str, Any], areas_payload: dict[str, Any], found_for: Any) -> Any:
    """Мини-hh: справочники, поиск с управляемым `found` и карточки вакансий."""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/professional_roles":
            return httpx.Response(200, json=roles_payload)
        if path.startswith("/areas/"):
            return httpx.Response(200, json=areas_payload)
        if path.startswith("/vacancies/"):
            return httpx.Response(200, json=vacancy_detail(path.rsplit("/", 1)[1]))
        found, ids = found_for(request.url.params)
        items = [vacancy_item(vacancy_id) for vacancy_id in ids]
        return httpx.Response(200, json=search_response(items, found=found))

    return handler


@respx.mock
async def test_writes_three_datasets_with_metadata(
    tmp_path: Path,
    config: IngestConfig,
    roles_payload: dict[str, Any],
    areas_payload: dict[str, Any],
):
    respx.route(host="api.hh.ru").mock(
        side_effect=router(roles_payload, areas_payload, lambda _: (2, ["1", "2"]))
    )
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=lambda dataset: JsonLinesWriter(
                tmp_path, dataset, DAY.isoformat(), "run-1"
            ),
            config=config,
            now=NOW,
        )

    vacancies = read_dataset(tmp_path, DATASET_VACANCIES)
    details = read_dataset(tmp_path, DATASET_DETAILS)
    reference = read_dataset(tmp_path, DATASET_REFERENCE)

    assert stats.records_written == 2
    assert len(vacancies) == 2
    assert len(details) == 2
    assert {row["_reference_kind"] for row in reference} == {"professional_role", "area"}

    record = vacancies[0]
    assert record["_source"] == "hh"
    assert record["_source_id"] == "1"
    assert record["_ingestion_date"] == "2026-08-27"
    assert record["_observed_date"] == "2026-08-27"
    assert record["_is_backfill"] is False
    assert record["_run_id"] == stats.run_id
    assert record["published_at"] == "2026-08-27T10:00:00+0500"
    # Сырой payload сохранён целиком и не содержит наших метаданных.
    raw = json.loads(record["_raw"])
    assert raw["id"] == "1"
    assert not any(key.startswith("_") for key in raw)


@respx.mock
async def test_backfill_separates_published_from_observed(
    tmp_path: Path,
    config: IngestConfig,
    roles_payload: dict[str, Any],
    areas_payload: dict[str, Any],
):
    past = date(2026, 8, 20)
    respx.route(host="api.hh.ru").mock(
        side_effect=router(roles_payload, areas_payload, lambda _: (1, ["1"]))
    )
    async with httpx.AsyncClient() as http:
        await ingest_day(
            past,
            client=make_client(http, config),
            writer_factory=lambda dataset: JsonLinesWriter(
                tmp_path, dataset, past.isoformat(), "run-1"
            ),
            config=config,
            fetch_details=False,
            now=NOW,
        )

    record = read_dataset(tmp_path, DATASET_VACANCIES, past)[0]
    assert record["_ingestion_date"] == "2026-08-20"
    assert record["_observed_date"] == "2026-08-27"
    assert record["_is_backfill"] is True


@respx.mock
async def test_splits_oversized_window_and_deduplicates(
    tmp_path: Path,
    config: IngestConfig,
    roles_payload: dict[str, Any],
    areas_payload: dict[str, Any],
):
    def found_for(params: httpx.QueryParams) -> tuple[int, list[str]]:
        # Сутки не влезают в лимит, любая половина влезает.
        if params["date_from"].endswith("T00:00:00+0500") and params["date_to"].endswith(
            "T23:59:59+0500"
        ):
            return 5000, []
        return 2, ["1", "2"]  # один и тот же id в обеих половинах

    respx.route(host="api.hh.ru").mock(side_effect=router(roles_payload, areas_payload, found_for))
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, config),
            writer_factory=lambda dataset: JsonLinesWriter(
                tmp_path, dataset, DAY.isoformat(), "run-1"
            ),
            config=config,
            fetch_details=True,
            now=NOW,
        )

    assert stats.splits[Action.SPLIT_TIME] == 1
    assert stats.windows_processed == 2
    assert stats.records_fetched == 4
    assert stats.records_written == 2
    assert stats.duplicates == 2
    # Карточки тянутся только для новых id, а не на каждое появление.
    assert stats.details_fetched == 2
    assert len(read_dataset(tmp_path, DATASET_VACANCIES)) == 2


@respx.mock
async def test_reports_loss_but_still_writes_what_it_can(
    tmp_path: Path,
    config: IngestConfig,
    roles_payload: dict[str, Any],
    areas_payload: dict[str, Any],
):
    def found_for(params: httpx.QueryParams) -> tuple[int, list[str]]:
        # Перегружена только ветка, начинающаяся в полночь: она додробится
        # до часа, потом до одной роли и одной области — и всё равно не влезет.
        if params["date_from"].endswith("T00:00:00+0500"):
            return 9000, ["1"]
        return 2, ["2", "3"]

    respx.route(host="api.hh.ru").mock(side_effect=router(roles_payload, areas_payload, found_for))
    deep = replace(config, max_depth=10)
    async with httpx.AsyncClient() as http:
        stats = await ingest_day(
            DAY,
            client=make_client(http, deep),
            writer_factory=lambda dataset: JsonLinesWriter(
                tmp_path, dataset, DAY.isoformat(), "run-1"
            ),
            config=deep,
            fetch_details=False,
            now=NOW,
        )

    # 2 роли × 2 области — четыре листа, дальше дробить нечем.
    assert len(stats.lost_windows) == 4
    assert stats.estimated_loss == 4 * (9000 - 2000)
    assert stats.splits[Action.SPLIT_ROLE] > 0
    assert stats.splits[Action.SPLIT_AREA] > 0
    assert stats.records_written > 0


@respx.mock
async def test_second_run_does_not_double_rows(
    tmp_path: Path,
    config: IngestConfig,
    roles_payload: dict[str, Any],
    areas_payload: dict[str, Any],
):
    respx.route(host="api.hh.ru").mock(
        side_effect=router(roles_payload, areas_payload, lambda _: (2, ["1", "2"]))
    )
    async with httpx.AsyncClient() as http:
        client = make_client(http, config)
        for run_id in ("run-1", "run-2"):
            await ingest_day(
                DAY,
                client=client,
                writer_factory=lambda dataset, run_id=run_id: JsonLinesWriter(
                    tmp_path, dataset, DAY.isoformat(), run_id
                ),
                config=config,
                fetch_details=False,
                now=NOW,
            )

    # Инвариант 1: повторный прогон за ту же дату не удваивает строки.
    assert len(read_dataset(tmp_path, DATASET_VACANCIES)) == 2
    assert len(list((tmp_path / DATASET_VACANCIES / f"dt={DAY.isoformat()}").glob("*.jsonl"))) == 1


def test_build_record_keeps_business_fields_untouched():
    meta = RecordMeta(
        source="hh",
        run_id="run-1",
        ingested_at=NOW,
        ingestion_date=DAY,
        observed_date=DAY,
        is_backfill=False,
    )
    payload = vacancy_item("42")
    record = build_record(payload, source_id="42", source_url="https://hh.kz/vacancy/42", meta=meta)

    assert record["name"] == payload["name"]
    assert record["salary"] == payload["salary"]
    assert record["_ingested_at"] == "2026-08-27T05:00:00+00:00"
    assert json.loads(record["_raw"]) == payload
