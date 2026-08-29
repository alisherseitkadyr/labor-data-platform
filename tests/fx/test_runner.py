"""Прогон курсов: деление на quant, признак переноса, партиция bronze."""

import io
import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
import respx

from labor_market.bronze.schema import RATES
from labor_market.bronze.writer import ParquetPartitionWriter
from labor_market.errors import RatesUnavailableError
from labor_market.fx.client import NbkRatesClient
from labor_market.fx.runner import ingest_rates
from labor_market.storage.partition import PartitionLayout, PartitionPublisher
from tests.fakes import FakeObjectStore

FEED_URL = "https://nbk.test/rss/get_rates.cfm"
FIXTURES = Path(__file__).parent.parent / "fixtures" / "nbk"

BUSINESS_DAY = date(2026, 8, 18)
CARRIED_DAY = date(2026, 8, 17)
NOW = datetime(2026, 8, 18, 9, 0, tzinfo=UTC)
PREFIX = "bronze/nbk_rates/dt=2026-08-18/"


@pytest.fixture
def store() -> FakeObjectStore:
    return FakeObjectStore()


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.xml").read_text(encoding="utf-8")


def writer(store: FakeObjectStore, day: date, run_id: str = "run-1") -> ParquetPartitionWriter:
    publisher = PartitionPublisher(
        store,
        dataset=RATES.name,
        day=day,
        run_id=run_id,
        source=RATES.source,
        layout=PartitionLayout(),
    )
    return ParquetPartitionWriter(RATES, publisher)


def run(store: FakeObjectStore, name: str, day: date, run_id: str = "run-1"):
    respx.get(FEED_URL).mock(return_value=httpx.Response(200, text=fixture(name)))
    with httpx.Client() as http:
        client = NbkRatesClient(
            http,
            base_url=FEED_URL,
            user_agent="labor-market-tests/0.1",
            max_attempts=2,
            max_backoff=0.0,
        )
        return ingest_rates(
            day, client=client, writer=writer(store, day, run_id), run_id=run_id, now=NOW
        )


def rows(store: FakeObjectStore, prefix: str = PREFIX) -> list[dict[str, object]]:
    return [
        row
        for key in store.keys(prefix)
        if key.endswith(".parquet")
        for row in pq.read_table(io.BytesIO(store.objects[key])).to_pylist()
    ]


@respx.mock
def test_publishes_a_partition_with_every_currency(store: FakeObjectStore):
    stats = run(store, "business_day", BUSINESS_DAY)

    assert stats.currencies == 48
    published = rows(store)
    assert len(published) == 48
    assert json.loads(store.objects[PREFIX + "_SUCCESS"])["rows"] == 48


@respx.mock
def test_rate_is_divided_by_quant(store: FakeObjectStore):
    """Без деления курс драма был бы завышен ровно в 10 раз."""
    run(store, "business_day", BUSINESS_DAY)
    dram = next(row for row in rows(store) if row["currency"] == "AMD")

    assert dram["quant"] == 10
    assert dram["rate_raw"] == Decimal("12.650000")
    assert dram["rate_to_kzt"] == Decimal("1.265000")


@respx.mock
def test_unit_currency_keeps_its_rate(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY)
    usd = next(row for row in rows(store) if row["currency"] == "USD")

    assert usd["quant"] == 1
    assert usd["rate_to_kzt"] == usd["rate_raw"]


@respx.mock
def test_carried_forward_day_is_flagged_on_every_row(store: FakeObjectStore):
    stats = run(store, "carried_forward", CARRIED_DAY, "run-c")

    assert stats.is_carried_forward_heuristic is True
    published = rows(store, "bronze/nbk_rates/dt=2026-08-17/")
    assert all(row["is_carried_forward_heuristic"] for row in published)
    # Признак — вывод ingest, поэтому сырые поля фида едут рядом с ним.
    assert all(row["rate_change"] == 0 for row in published)
    assert all(row["rate_index"] is None for row in published)


@respx.mock
def test_business_day_is_not_flagged(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY)

    assert not any(row["is_carried_forward_heuristic"] for row in rows(store))


@respx.mock
def test_metadata_and_raw_payload(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY)
    usd = next(row for row in rows(store) if row["currency"] == "USD")

    assert usd["_source"] == "nbk"
    assert usd["_source_id"] == "2026-08-18:USD"
    assert usd["_ingestion_date"] == BUSINESS_DAY
    # Прогон за сегодняшнюю дату источника — не backfill.
    assert usd["_is_backfill"] is False
    assert usd["rate_date"] == BUSINESS_DAY
    # `_raw` — ровно то, что прислал фид: посчитанные поля туда не текут.
    raw = json.loads(str(usd["_raw"]))
    assert raw["title"] == "USD"
    assert "rate_to_kzt" not in raw
    assert "is_carried_forward_heuristic" not in raw


@respx.mock
def test_schema_is_the_declared_one(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY)
    table = pq.read_table(io.BytesIO(store.objects[PREFIX + "part-0000.parquet"]))

    assert table.schema.equals(RATES.schema)


@respx.mock
def test_marker_bounds_cover_the_rate_date(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY)
    marker = json.loads(store.objects[PREFIX + "_SUCCESS"])

    assert marker["bounds_column"] == "rate_date"
    assert marker["bounds_min"] == marker["bounds_max"] == "2026-08-18"


@respx.mock
def test_rerun_replaces_the_partition(store: FakeObjectStore):
    run(store, "business_day", BUSINESS_DAY, "run-1")
    run(store, "business_day", BUSINESS_DAY, "run-2")

    # Инвариант 1: повторный прогон не удваивает строки.
    assert len(rows(store)) == 48
    assert json.loads(store.objects[PREFIX + "_SUCCESS"])["run_id"] == "run-2"


@respx.mock
def test_date_without_data_publishes_nothing(store: FakeObjectStore):
    with pytest.raises(RatesUnavailableError):
        run(store, "no_data", date(2030, 1, 1))

    assert store.keys("bronze/") == []
    assert store.keys("_tmp/") == []
