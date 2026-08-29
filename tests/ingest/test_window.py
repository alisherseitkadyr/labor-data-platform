"""Логика разбиения окон: чистые функции, ни одного HTTP-вызова."""

from datetime import datetime, timedelta

import pytest

from labor_market.common.timeutils import SOURCE_TZ
from labor_market.errors import WindowDepthExceededError
from labor_market.ingest.window import (
    MAX_OFFSET,
    MAX_RESULTS,
    PAGE_LIMIT,
    Action,
    Window,
    decide,
    pages_for,
    split_by_region,
    split_time,
)

REGIONS = ("7700000000000", "7800000000000", "5500000000000")


def make_window(hours: float = 24, **kwargs: object) -> Window:
    start = datetime(2026, 8, 27, tzinfo=SOURCE_TZ)
    return Window(start=start, end=start + timedelta(hours=hours), **kwargs)  # type: ignore[arg-type]


def test_offset_ceiling_matches_the_source():
    # Потолок источника — 10 000 записей: offset * limit >= 10_000 даёт ошибку.
    assert MAX_RESULTS == 10_000
    assert PAGE_LIMIT == 100
    assert MAX_OFFSET == 99


def test_fetch_when_within_limit():
    decision = decide(make_window(), MAX_RESULTS, regions=REGIONS, max_depth=5)
    assert decision.action is Action.FETCH


def test_region_is_the_first_axis():
    decision = decide(make_window(), MAX_RESULTS + 1, regions=REGIONS, max_depth=5)
    assert decision.action is Action.SPLIT_REGION
    # Регионы — веер, а не половинки: region_code принимает одно значение.
    assert [window.region_code for window in decision.windows] == list(REGIONS)
    assert {window.depth for window in decision.windows} == {1}


def test_time_split_is_binary_and_covers_the_window():
    window = make_window(region_code="7700000000000")
    decision = decide(window, 20_000, regions=REGIONS, max_depth=5)
    assert decision.action is Action.SPLIT_TIME
    left, right = decision.windows
    assert left.end == right.start
    assert left.duration + right.duration == window.duration
    assert left.region_code == right.region_code == "7700000000000"


def test_time_split_repeats_until_an_hour():
    window = make_window(hours=2, region_code="7700000000000")
    left, _ = split_time(window)
    assert left.duration == timedelta(hours=1)
    assert decide(left, 20_000, regions=REGIONS, max_depth=9).action is Action.REPORT_LOSS


def test_reports_loss_when_nothing_left_to_split():
    window = make_window(hours=1, region_code="7700000000000")
    decision = decide(window, 20_000, regions=REGIONS, max_depth=5)
    assert decision.action is Action.REPORT_LOSS
    assert decision.windows == ()


def test_depth_limit_raises_instead_of_silent_skip():
    window = make_window(region_code="7700000000000", depth=5)
    with pytest.raises(WindowDepthExceededError):
        decide(window, 20_000, regions=REGIONS, max_depth=5)


def test_region_split_needs_a_dictionary():
    with pytest.raises(ValueError, match="справочник регионов пуст"):
        split_by_region(make_window(), ())


def test_split_refuses_degenerate_window():
    start = datetime(2026, 8, 27, tzinfo=SOURCE_TZ)
    with pytest.raises(ValueError, match="слишком короткое"):
        split_time(Window(start=start, end=start))


@pytest.mark.parametrize(
    ("total", "expected"),
    [(0, 0), (1, 1), (100, 1), (101, 2), (10_000, 100), (50_000, 100)],
)
def test_pages_for_never_exceeds_the_ceiling(total: int, expected: int):
    assert pages_for(total) == expected


def test_adjacent_time_windows_do_not_share_a_boundary_second():
    """Границы у источника включительные, поэтому окна не должны касаться."""
    window = make_window(hours=4)
    left, right = split_time(window)
    # Окна полуоткрытые: конец левого совпадает с началом правого,
    # а расходятся они уже в параметрах запроса — см. test_client.
    assert left.end == right.start
    assert left.duration + right.duration == window.duration
