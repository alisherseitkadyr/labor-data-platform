"""Инвариант 4: сутки считаются в Asia/Almaty, а не в UTC."""

from datetime import UTC, date, datetime

from kz_labor.common.ids import new_run_id
from kz_labor.common.timeutils import day_bounds, ingestion_date, to_hh_param


def test_day_bounds_are_almaty_midnights():
    start, end = day_bounds(date(2026, 8, 27))
    assert start.isoformat() == "2026-08-27T00:00:00+05:00"
    assert end.isoformat() == "2026-08-28T00:00:00+05:00"


def test_late_evening_utc_belongs_to_next_almaty_day():
    # 20:00 UTC 26-го — это уже 01:00 27-го по Алматы.
    moment = datetime(2026, 8, 26, 20, 0, tzinfo=UTC)
    assert ingestion_date(moment) == date(2026, 8, 27)


def test_hh_param_carries_offset():
    start, _ = day_bounds(date(2026, 8, 27))
    assert to_hh_param(start) == "2026-08-27T00:00:00+0500"


def test_run_id_is_sortable_and_unique():
    moment = datetime(2026, 8, 27, 5, 0, tzinfo=UTC)
    first, second = new_run_id(moment), new_run_id(moment)
    assert first.startswith("20260827T050000Z-")
    assert first != second
