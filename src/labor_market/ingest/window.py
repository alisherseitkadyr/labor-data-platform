"""Обход потолка выдачи trudvsem: чистая логика разбиения окон.

API отдаёт `meta.total` целиком, но выдать может максимум 10 000 записей:
`offset` — это номер страницы, и он упирается в `offset * limit >= 10_000`.
Значит окно, в котором нашлось больше, надо дробить.

Оси в порядке эскалации: сначала регион, потом время. Регион — веер, а не
деление пополам: `region_code` принимает ровно одно значение (повтор параметра
даёт status 500, перечисление через запятую — тихий total=0). Время делится
бинарно.

Здесь нет ни HTTP, ни IO — только решения.
"""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Final

from labor_market.errors import WindowDepthExceededError

MAX_RESULTS: Final = 10_000
PAGE_LIMIT: Final = 100
MAX_OFFSET: Final = MAX_RESULTS // PAGE_LIMIT - 1
MIN_WINDOW: Final = timedelta(hours=1)


class Action(StrEnum):
    """Что делать с окном после того, как узнали `meta.total`."""

    FETCH = "fetch"
    SPLIT_REGION = "split_region"
    SPLIT_TIME = "split_time"
    REPORT_LOSS = "report_loss"


@dataclass(frozen=True, slots=True)
class Window:
    """Полуоткрытый интервал изменения вакансии плюс необязательный регион.

    `region_code is None` — запрос без фильтра, то есть вся страна.
    """

    start: datetime
    end: datetime
    region_code: str | None = None
    depth: int = 0

    @property
    def duration(self) -> timedelta:
        return self.end - self.start

    @property
    def label(self) -> str:
        """Короткое имя окна для логов и отчёта о потерях."""
        span = f"{self.start.isoformat()}..{self.end.isoformat()}"
        return span if self.region_code is None else f"{span} region={self.region_code}"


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
    return (
        replace(window, end=midpoint, depth=window.depth + 1),
        replace(window, start=midpoint, depth=window.depth + 1),
    )


def split_by_region(window: Window, regions: Sequence[str]) -> tuple[Window, ...]:
    """Развернуть окно в по одному на регион: набор регионов запросом не выразить."""
    if not regions:
        raise ValueError("справочник регионов пуст — дробить не по чему")
    return tuple(replace(window, region_code=code, depth=window.depth + 1) for code in regions)


def pages_for(total: int) -> int:
    """Сколько страниц реально можно вычитать: потолок источника — 10 000 записей."""
    available = min(total, MAX_RESULTS)
    return min((available + PAGE_LIMIT - 1) // PAGE_LIMIT, MAX_OFFSET + 1)


def decide(window: Window, total: int, *, regions: Sequence[str], max_depth: int) -> Decision:
    """Что делать с окном: забирать, дробить или признать потерю.

    Эскалация: регион → время. Исчерпание глубины — исключение,
    а не молчаливый пропуск.
    """
    if total <= MAX_RESULTS:
        return Decision(Action.FETCH)

    if window.depth >= max_depth:
        raise WindowDepthExceededError(window.label, window.depth)

    if window.region_code is None:
        return Decision(Action.SPLIT_REGION, split_by_region(window, regions))

    if window.duration > MIN_WINDOW:
        return Decision(Action.SPLIT_TIME, split_time(window))

    # Один регион, один час — и всё равно больше 10 000. Дробить больше нечем:
    # это предел источника, о нём честно сообщаем в статистике.
    return Decision(Action.REPORT_LOSS)
