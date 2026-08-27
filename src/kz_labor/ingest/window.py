"""Обход лимита пагинации hh: чистая логика разбиения окон.

hh отдаёт `found` целиком, но выдать может максимум 2000 записей
(`page * per_page <= 2000`). Значит окно, в котором нашлось больше,
надо дробить, пока каждая часть не влезет в лимит.

Здесь нет ни HTTP, ни IO — только решения. Всё тестируется без сети.
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Final

from kz_labor.errors import WindowDepthExceededError

MAX_RESULTS: Final = 2000
MIN_WINDOW: Final = timedelta(hours=1)


class Action(StrEnum):
    """Что делать с окном после того, как узнали `found`."""

    FETCH = "fetch"
    SPLIT_TIME = "split_time"
    SPLIT_ROLE = "split_role"
    SPLIT_AREA = "split_area"
    REPORT_LOSS = "report_loss"


@dataclass(frozen=True, slots=True)
class Window:
    """Полуоткрытый интервал публикации плюс необязательные фильтры.

    `role_ids is None` означает «без фильтра по ролям», то есть весь справочник;
    после разбиения там всегда явный набор.
    """

    start: datetime
    end: datetime
    role_ids: tuple[str, ...] | None = None
    area_ids: tuple[str, ...] | None = None
    depth: int = 0

    @property
    def duration(self) -> timedelta:
        return self.end - self.start

    @property
    def label(self) -> str:
        """Короткое имя окна для логов и отчёта о потерях."""
        parts = [f"{self.start.isoformat()}..{self.end.isoformat()}"]
        if self.role_ids is not None:
            parts.append(f"roles={len(self.role_ids)}")
        if self.area_ids is not None:
            parts.append(f"areas={len(self.area_ids)}")
        return " ".join(parts)


@dataclass(frozen=True, slots=True)
class Decision:
    """Результат `decide`: что делать и на какие окна разбивать."""

    action: Action
    windows: tuple[Window, ...] = ()


def split_time(window: Window) -> tuple[Window, Window]:
    """Разрезать окно пополам по времени."""
    midpoint = window.start + window.duration / 2
    if midpoint in (window.start, window.end):
        raise ValueError(f"окно {window.label} слишком короткое для деления")
    left = replace(window, end=midpoint, depth=window.depth + 1)
    right = replace(window, start=midpoint, depth=window.depth + 1)
    return left, right


def _halve(values: Sequence[str]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    midpoint = len(values) // 2
    return tuple(values[:midpoint]), tuple(values[midpoint:])


def split_by_role(window: Window, roles: Sequence[str]) -> tuple[Window, Window]:
    """Разделить набор ролей пополам. Рекурсия остаётся бинарной."""
    pool = window.role_ids if window.role_ids is not None else tuple(roles)
    if len(pool) < 2:  # noqa: PLR2004 — делить нечего
        raise ValueError(f"нечего делить: ролей {len(pool)}")
    left, right = _halve(pool)
    return (
        replace(window, role_ids=left, depth=window.depth + 1),
        replace(window, role_ids=right, depth=window.depth + 1),
    )


def split_by_area(window: Window, areas: Sequence[str]) -> tuple[Window, Window]:
    """Разделить набор областей пополам."""
    pool = window.area_ids if window.area_ids is not None else tuple(areas)
    if len(pool) < 2:  # noqa: PLR2004 — делить нечего
        raise ValueError(f"нечего делить: областей {len(pool)}")
    left, right = _halve(pool)
    return (
        replace(window, area_ids=left, depth=window.depth + 1),
        replace(window, area_ids=right, depth=window.depth + 1),
    )


def decide(
    window: Window,
    found: int,
    *,
    roles: Sequence[str],
    areas: Sequence[str],
    max_depth: int,
) -> Decision:
    """Что делать с окном: забирать, дробить или признать потерю.

    Эскалация: время → роли (когда окно сузилось до часа) → области.
    Исчерпание глубины — исключение, а не молчаливый пропуск.
    """
    if found <= MAX_RESULTS:
        return Decision(Action.FETCH)

    if window.depth >= max_depth:
        raise WindowDepthExceededError(window.label, window.depth)

    if window.duration > MIN_WINDOW:
        return Decision(Action.SPLIT_TIME, split_time(window))

    role_pool = window.role_ids if window.role_ids is not None else tuple(roles)
    if len(role_pool) > 1:
        return Decision(Action.SPLIT_ROLE, split_by_role(window, roles))

    area_pool = window.area_ids if window.area_ids is not None else tuple(areas)
    if len(area_pool) > 1:
        return Decision(Action.SPLIT_AREA, split_by_area(window, areas))

    # Час, одна роль, одна область — и всё равно больше 2000. Дробить больше нечем:
    # это предел источника, о нём честно сообщаем в статистике.
    return Decision(Action.REPORT_LOSS)
