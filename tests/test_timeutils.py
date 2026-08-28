"""Инвариант 4: сутки считаются в таймзоне источника (Europe/Moscow)."""

from datetime import UTC, date, datetime

from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import day_bounds, ingestion_date, to_api_param


def test_day_bounds_are_source_midnights():
    start, end = day_bounds(date(2026, 8, 27))
    assert start.isoformat() == "2026-08-27T00:00:00+03:00"
    assert end.isoformat() == "2026-08-28T00:00:00+03:00"


def test_late_evening_utc_belongs_to_next_source_day():
    # 22:00 UTC 26-го — это уже 01:00 27-го по Москве.
    assert ingestion_date(datetime(2026, 8, 26, 22, 0, tzinfo=UTC)) == date(2026, 8, 27)


def test_api_param_is_utc_with_z():
    start, _ = day_bounds(date(2026, 8, 27))
    # Источник принимает ISO 8601 с Z, поэтому московская полночь уезжает в 21:00 UTC.
    assert to_api_param(start) == "2026-08-26T21:00:00Z"


def test_run_id_is_sortable_and_unique():
    moment = datetime(2026, 8, 27, 5, 0, tzinfo=UTC)
    first, second = new_run_id(moment), new_run_id(moment)
    assert first.startswith("20260827T050000Z-")
    assert first != second
