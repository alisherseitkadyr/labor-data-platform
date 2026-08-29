"""Единственное место, где живут таймзоны платформы.

Инвариант 4: границы суток и даты партиций считаются в таймзоне источника.
trudvsem отдаёт `date_modify` с +0300, поэтому сутки режутся по Москве —
иначе вакансии позднего вечера уезжают в соседнюю партицию.

У курсов Нацбанка своя таймзона: «сегодня» для фида — это сегодня в Алматы.
Она нужна ровно для одного решения — считать ли дату будущей, — но держать
её здесь же правильнее, чем разводить таймзоны по модулям.
"""

from datetime import UTC, date, datetime, time, timedelta
from typing import Final
from zoneinfo import ZoneInfo

SOURCE_TZ: Final = ZoneInfo("Europe/Moscow")
FX_SOURCE_TZ: Final = ZoneInfo("Asia/Almaty")


def utc_now() -> datetime:
    """Текущий момент в UTC, всегда aware."""
    return datetime.now(UTC)


def today_source(now: datetime | None = None) -> date:
    """Сегодняшняя дата в таймзоне источника."""
    return (now or utc_now()).astimezone(SOURCE_TZ).date()


def today_fx(now: datetime | None = None) -> date:
    """Сегодняшняя дата по таймзоне Нацбанка РК.

    Алматы впереди Москвы, то есть «сегодня» здесь наступает раньше. Для
    вопроса «эта дата ещё в будущем?» это безопасная сторона ошибки: лишняя
    дата будет признана прошедшей и её пустота даст явный сбой, а не тихий
    пропуск.
    """
    return (now or utc_now()).astimezone(FX_SOURCE_TZ).date()


def ingestion_date(moment: datetime) -> date:
    """Дата партиции, которой принадлежит момент времени."""
    return moment.astimezone(SOURCE_TZ).date()


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """Полуоткрытый интервал суток [00:00, 24:00) в таймзоне источника."""
    start = datetime.combine(day, time.min, tzinfo=SOURCE_TZ)
    end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=SOURCE_TZ)
    return start, end


def to_api_param(moment: datetime) -> str:
    """Момент в формате, который принимает trudvsem: ISO 8601 в UTC с Z."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
