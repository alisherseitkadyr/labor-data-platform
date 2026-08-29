"""Прогон загрузчика курсов: фид → записи → партиция bronze.

Runner не знает ни про MinIO, ни про Parquet: он пишет в RecordWriter,
который приходит снаружи, — как и ingest вакансий.
"""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Final

import structlog

from labor_market.bronze.records import RecordMeta, build_record
from labor_market.bronze.writer import RecordWriter
from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import today_source, utc_now
from labor_market.fx.client import NbkRatesClient
from labor_market.fx.models import RateItem, RatesDocument

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

SOURCE: Final = "nbk"


@dataclass(slots=True)
class FxStats:
    """Итог прогона: то, что печатается в конце и возвращается наружу."""

    run_id: str
    rate_date: date
    started_at: datetime
    finished_at: datetime | None = None
    currencies: int = 0
    is_carried_forward_heuristic: bool = False

    @property
    def duration_seconds(self) -> float:
        if self.finished_at is None:
            return 0.0
        return (self.finished_at - self.started_at).total_seconds()

    def as_log_kwargs(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "rate_date": self.rate_date.isoformat(),
            "duration_seconds": round(self.duration_seconds, 2),
            "currencies": self.currencies,
            "is_carried_forward_heuristic": self.is_carried_forward_heuristic,
        }


def rate_to_kzt(item: RateItem) -> Decimal:
    """Курс за одну единицу валюты.

    `quant` — сколько единиц стоят опубликованные тенге: у драма 10,
    у донга 10 000. Без деления курс завышается ровно в `quant` раз.
    """
    return item.rate / item.quant


def build_rate_record(
    item: RateItem, raw: dict[str, str | None], *, document: RatesDocument, meta: RecordMeta
) -> dict[str, Any]:
    """Сырые поля фида плюс посчитанные плюс метаданные ingestion.

    `_raw` остаётся в точности тем, что прислал источник: посчитанные поля
    добавляются поверх записи, но в сырой payload не попадают.
    """
    record = build_record(
        {key: value for key, value in raw.items() if value is not None},
        source_id=f"{document.rate_date.isoformat()}:{item.currency}",
        source_url="",
        meta=meta,
    )
    record["rate_date"] = document.rate_date.isoformat()
    record["rate_to_kzt"] = rate_to_kzt(item)
    record["is_carried_forward_heuristic"] = document.is_carried_forward
    return record


def ingest_rates(
    day: date,
    *,
    client: NbkRatesClient,
    writer: RecordWriter,
    run_id: str | None = None,
    now: datetime | None = None,
) -> FxStats:
    """Забрать курсы за дату и опубликовать партицию bronze."""
    moment = now or utc_now()
    stats = FxStats(run_id or new_run_id(moment), day, started_at=moment)
    observed = today_source(moment)
    meta = RecordMeta(
        source=SOURCE,
        run_id=stats.run_id,
        ingested_at=moment,
        ingestion_date=day,
        observed_date=observed,
        is_backfill=day != observed,
    )

    log.info("fx.start", run_id=stats.run_id, date=day.isoformat(), backfill=meta.is_backfill)
    try:
        document, raw_items = client.fetch(day)
        for item, raw in zip(document.items, raw_items, strict=True):
            writer.write(build_rate_record(item, raw, document=document, meta=meta))
        stats.currencies = len(document.items)
        stats.is_carried_forward_heuristic = document.is_carried_forward
    except BaseException:
        # Любой сбой — партиция остаётся прежней, а не наполовину переписанной.
        writer.discard()
        raise
    else:
        writer.close()
    finally:
        stats.finished_at = utc_now()

    if stats.is_carried_forward_heuristic:
        # Не ошибка: у Нацбанка бывают дни без пересчёта, и фид отдаёт
        # последний доступный курс. Но знать об этом надо.
        log.info("fx.carried_forward", date=day.isoformat(), currencies=stats.currencies)
    log.info("fx.finished", **stats.as_log_kwargs())
    return stats
