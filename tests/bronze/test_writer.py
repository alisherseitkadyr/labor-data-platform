"""ParquetPartitionWriter: части, схема, границы и поведение при сбое."""

import io
import json
from datetime import UTC, date, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from labor_market.bronze.records import RecordMeta, build_record
from labor_market.bronze.schema import REGIONS, VACANCIES
from labor_market.bronze.writer import ParquetPartitionWriter
from labor_market.storage.partition import PartitionLayout, PartitionPublisher
from tests.fakes import FakeObjectStore

DAY = date(2026, 8, 27)
TARGET = "bronze/trudvsem_vacancies/dt=2026-08-27/"
MARKER = TARGET + "_SUCCESS"

META = RecordMeta(
    source="trudvsem",
    run_id="run-1",
    ingested_at=datetime(2026, 8, 27, 9, 0, tzinfo=UTC),
    ingestion_date=DAY,
    observed_date=DAY,
    is_backfill=False,
)


def writer(store: FakeObjectStore, *, rows_per_file: int = 50_000) -> ParquetPartitionWriter:
    publisher = PartitionPublisher(
        store,
        dataset=VACANCIES.name,
        day=DAY,
        run_id="run-1",
        source=VACANCIES.source,
        layout=PartitionLayout(),
    )
    return ParquetPartitionWriter(VACANCIES, publisher, rows_per_file=rows_per_file)


def vacancy(index: int, **extra: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "id": str(index),
        "job-name": f"Инженер {index}",
        "region": {"region_code": "7700000000000", "name": "Город Москва"},
        **extra,
    }
    return build_record(payload, source_id=str(index), source_url="", meta=META)


def read_part(store: FakeObjectStore, name: str) -> pa.Table:
    return pq.read_table(io.BytesIO(store.objects[TARGET + name]))


def test_writes_parquet_with_the_declared_schema():
    store = FakeObjectStore()
    with writer(store) as sink:
        sink.write(vacancy(1))
        sink.write(vacancy(2))

    table = read_part(store, "part-0000.parquet")
    assert table.schema.equals(VACANCIES.schema)
    assert table.column("id").to_pylist() == ["1", "2"]
    assert table.column("job_name").to_pylist() == ["Инженер 1", "Инженер 2"]


def test_schema_holds_even_when_a_column_is_entirely_null():
    """Ради этого схема задаётся явно: вывод типов дал бы здесь `null`."""
    store = FakeObjectStore()
    with writer(store) as sink:
        sink.write(vacancy(1))

    table = read_part(store, "part-0000.parquet")
    assert table.column("salary_min").to_pylist() == [None]
    assert table.schema.field("salary_min").type == pa.int64()
    assert table.schema.field("date_modify").type == pa.timestamp("us", tz="UTC")


def test_splits_into_parts_by_row_count():
    store = FakeObjectStore()
    with writer(store, rows_per_file=2) as sink:
        for index in range(5):
            sink.write(vacancy(index))

    parts = [key for key in store.keys(TARGET) if key.endswith(".parquet")]
    assert [key.rsplit("/", 1)[-1] for key in parts] == [
        "part-0000.parquet",
        "part-0001.parquet",
        "part-0002.parquet",
    ]
    assert [read_part(store, f"part-{i:04d}.parquet").num_rows for i in range(3)] == [2, 2, 1]


def test_empty_partition_still_carries_one_file_with_the_schema():
    # Пустой префикс ClickHouse не прочитает: glob `*.parquet` на нём падает.
    store = FakeObjectStore()
    writer(store).close()

    table = read_part(store, "part-0000.parquet")
    assert table.num_rows == 0
    assert table.schema.equals(VACANCIES.schema)
    assert json.loads(store.objects[MARKER])["rows"] == 0


def test_marker_records_partition_size_and_date_modify_bounds():
    store = FakeObjectStore()
    with writer(store) as sink:
        sink.write(vacancy(1, date_modify="2026-08-27T23:30:00+03:00"))
        sink.write(vacancy(2, date_modify="2026-08-27T01:00:00+03:00"))
        sink.write(vacancy(3))

    marker = json.loads(store.objects[MARKER])
    assert marker["rows"] == 3
    assert marker["partition_size_bytes"] == len(store.objects[TARGET + "part-0000.parquet"])
    assert marker["bounds_column"] == "date_modify"
    assert marker["bounds_min"] == "2026-08-26T22:00:00+00:00"
    assert marker["bounds_max"] == "2026-08-27T20:30:00+00:00"


def test_regions_dataset_has_no_bounds():
    store = FakeObjectStore()
    publisher = PartitionPublisher(
        store,
        dataset=REGIONS.name,
        day=DAY,
        run_id="run-1",
        source=REGIONS.source,
        layout=PartitionLayout(),
    )
    with ParquetPartitionWriter(REGIONS, publisher) as sink:
        sink.write(
            build_record(
                {
                    "region_code": "7700000000000",
                    "name": "Город Москва",
                    "_reference_kind": "region",
                },
                source_id="region:7700000000000",
                source_url="",
                meta=META,
            )
        )

    marker = json.loads(store.objects["bronze/trudvsem_regions/dt=2026-08-27/_SUCCESS"])
    assert marker["bounds_column"] is None
    assert marker["rows"] == 1


def test_failed_run_publishes_nothing_and_leaves_no_staging():
    store = FakeObjectStore()
    with (  # noqa: PT012 — падение должно случиться внутри writer'а
        pytest.raises(RuntimeError),
        writer(store, rows_per_file=1) as sink,
    ):
        sink.write(vacancy(1))
        raise RuntimeError("прогон упал")

    assert store.keys("bronze/") == []
    assert store.keys("_tmp/") == []
