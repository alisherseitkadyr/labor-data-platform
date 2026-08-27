"""Единственное место, где живёт таймзона платформы.

Инвариант 4: границы суток и даты партиций считаются в Asia/Almaty,
а не в UTC — иначе вакансии с 19:00 до 24:00 по Алматы уезжают в соседний день.
"""

from datetime import UTC, date, datetime, time, timedelta
from typing import Final
from zoneinfo import ZoneInfo

ALMATY: Final = ZoneInfo("Asia/Almaty")


def utc_now() -> datetime:
    """Текущий момент в UTC, всегда aware."""
    return datetime.now(UTC)


def today_almaty(now: datetime | None = None) -> date:
    """Сегодняшняя дата по Алматы."""
    return (now or utc_now()).astimezone(ALMATY).date()


def ingestion_date(moment: datetime) -> date:
    """Дата партиции, которой принадлежит момент времени."""
    return moment.astimezone(ALMATY).date()


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """Полуоткрытый интервал суток [00:00, 24:00) по Алматы."""
    start = datetime.combine(day, time.min, tzinfo=ALMATY)
    end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=ALMATY)
    return start, end


def to_hh_param(moment: datetime) -> str:
    """Момент в формате, который принимает hh: ISO 8601 с оффсетом."""
    return moment.astimezone(ALMATY).strftime("%Y-%m-%dT%H:%M:%S%z")
