"""Проекция записи на колонки bronze."""

import json
from datetime import UTC, date, datetime

import pytest

from labor_market.bronze.records import RecordMeta, build_record
from labor_market.bronze.schema import VACANCIES_SCHEMA, project_region, project_vacancy

META = RecordMeta(
    source="trudvsem",
    run_id="run-1",
    ingested_at=datetime(2026, 8, 27, 9, 0, tzinfo=UTC),
    ingestion_date=date(2026, 8, 27),
    observed_date=date(2026, 8, 27),
    is_backfill=False,
)


def record(payload: dict[str, object]) -> dict[str, object]:
    return build_record(payload, source_id="1", source_url="https://x", meta=META)


def test_projection_covers_every_column_of_the_schema():
    row = project_vacancy(record({"id": "1", "region": {"region_code": "77"}}))
    assert set(row) == set(VACANCIES_SCHEMA.names)


def test_nested_and_dashed_source_keys_land_in_columns():
    row = project_vacancy(
        record(
            {
                "id": "42",
                "job-name": "Инженер",
                "creation-date": "2026-08-20",
                "region": {"region_code": "7700000000000", "name": "Город Москва"},
                "company": {"name": "ООО Ромашка", "inn": "7700000000"},
                "salary": "от 90000",
                "salary_min": 90000,
                "currency": "«руб.»",
            }
        )
    )
    assert row["job_name"] == "Инженер"
    assert row["creation_date"] == date(2026, 8, 20)
    assert row["region_code"] == "7700000000000"
    assert row["region_name"] == "Город Москва"
    assert row["company_name"] == "ООО Ромашка"
    assert row["company_inn"] == "7700000000"
    assert row["salary_min"] == 90000
    assert row["salary_max"] is None
    assert row["currency"] == "«руб.»"


def test_date_modify_keeps_source_offset():
    # Инвариант 4 держится на смещении: сдвиг в UTC не должен его потерять.
    row = project_vacancy(
        record({"id": "1", "region": {}, "date_modify": "2026-08-27T23:30:00+03:00"})
    )
    modified = row["date_modify"]
    assert isinstance(modified, datetime)
    assert modified.astimezone(UTC) == datetime(2026, 8, 27, 20, 30, tzinfo=UTC)


def test_naive_date_modify_is_an_error_not_a_guess():
    with pytest.raises(ValueError, match="без таймзоны"):
        project_vacancy(record({"id": "1", "region": {}, "date_modify": "2026-08-27T23:30:00"}))


def test_nested_objects_survive_only_in_raw():
    row = project_vacancy(
        record(
            {
                "id": "1",
                "region": {},
                "requirement": {"education": "Высшее", "experience": "от 0"},
                "addresses": {"address": [{"location": "Москва"}]},
            }
        )
    )
    assert "requirement" not in row
    assert "addresses" not in row
    raw = json.loads(str(row["_raw"]))
    assert raw["requirement"]["experience"] == "от 0"
    assert raw["addresses"]["address"] == [{"location": "Москва"}]


def test_region_reference_projection():
    row = project_region(
        record(
            {"region_code": "7700000000000", "name": "Город Москва", "_reference_kind": "region"}
        )
    )
    assert row["region_code"] == "7700000000000"
    assert row["reference_kind"] == "region"
    assert row["_is_backfill"] is False
