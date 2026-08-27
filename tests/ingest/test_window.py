"""Логика разбиения окон: чистые функции, ни одного HTTP-вызова."""

from datetime import datetime, timedelta

import pytest

from kz_labor.common.timeutils import ALMATY
from kz_labor.errors import WindowDepthExceededError
from kz_labor.ingest.window import (
    MAX_RESULTS,
    Action,
    Window,
    decide,
    split_by_area,
    split_by_role,
    split_time,
)

ROLES = ("1", "2", "3", "4", "5")
AREAS = ("159", "160", "161")


def make_window(hours: float = 24, **kwargs: object) -> Window:
    start = datetime(2026, 8, 27, tzinfo=ALMATY)
    return Window(start=start, end=start + timedelta(hours=hours), **kwargs)  # type: ignore[arg-type]


def test_fetch_when_within_limit():
    assert decide(make_window(), MAX_RESULTS, roles=ROLES, areas=AREAS, max_depth=5).action is (
        Action.FETCH
    )


def test_split_time_when_over_limit():
    decision = decide(make_window(), MAX_RESULTS + 1, roles=ROLES, areas=AREAS, max_depth=5)
    assert decision.action is Action.SPLIT_TIME
    left, right = decision.windows
    assert left.end == right.start
    assert left.start == make_window().start
    assert right.end == make_window().end
    assert left.depth == right.depth == 1


def test_time_halves_cover_window_without_overlap():
    window = make_window()
    left, right = split_time(window)
    assert left.duration + right.duration == window.duration


def test_escalates_to_roles_at_one_hour():
    decision = decide(make_window(hours=1), 5000, roles=ROLES, areas=AREAS, max_depth=5)
    assert decision.action is Action.SPLIT_ROLE
    left, right = decision.windows
    assert left.role_ids is not None
    assert right.role_ids is not None
    # Набор делится пополам, а не по окну на роль.
    assert len(decision.windows) == 2
    assert tuple(left.role_ids) + tuple(right.role_ids) == ROLES


def test_role_split_is_binary_all_the_way_down():
    window = make_window(hours=1, role_ids=ROLES)
    left, _ = split_by_role(window, ROLES)
    assert left.role_ids == ("1", "2")
    deeper_left, deeper_right = split_by_role(left, ROLES)
    assert deeper_left.role_ids == ("1",)
    assert deeper_right.role_ids == ("2",)
    assert deeper_left.depth == 2


def test_escalates_to_areas_when_single_role_left():
    window = make_window(hours=1, role_ids=("7",))
    decision = decide(window, 5000, roles=ROLES, areas=AREAS, max_depth=5)
    assert decision.action is Action.SPLIT_AREA
    left, right = decision.windows
    assert left.area_ids == ("159",)
    assert right.area_ids == ("160", "161")


def test_area_split_halves_the_pool():
    window = make_window(hours=1, area_ids=AREAS)
    left, right = split_by_area(window, AREAS)
    assert tuple(left.area_ids or ()) + tuple(right.area_ids or ()) == AREAS


def test_reports_loss_when_nothing_left_to_split():
    window = make_window(hours=1, role_ids=("7",), area_ids=("159",))
    decision = decide(window, 5000, roles=ROLES, areas=AREAS, max_depth=5)
    assert decision.action is Action.REPORT_LOSS
    assert decision.windows == ()


def test_depth_limit_raises_instead_of_silent_skip():
    window = make_window(role_ids=ROLES, depth=5)
    with pytest.raises(WindowDepthExceededError):
        decide(window, 5000, roles=ROLES, areas=AREAS, max_depth=5)


def test_split_refuses_degenerate_window():
    start = datetime(2026, 8, 27, tzinfo=ALMATY)
    with pytest.raises(ValueError, match="слишком короткое"):
        split_time(Window(start=start, end=start))
