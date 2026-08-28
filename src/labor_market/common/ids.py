"""Идентификатор прогона: сортируемый по времени и уникальный."""

from datetime import UTC, datetime
from uuid import uuid4

from labor_market.common.timeutils import utc_now


def new_run_id(moment: datetime | None = None) -> str:
    """`20260827T101500Z-1a2b3c4d`: лексикографический порядок совпадает с временным."""
    stamp = (moment or utc_now()).astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{uuid4().hex[:8]}"
