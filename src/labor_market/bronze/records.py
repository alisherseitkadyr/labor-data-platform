"""Форма записи bronze: бизнес-поля источника плюс метаданные ingestion.

Живёт в bronze, а не в ingest: и вакансии, и курсы валют собирают запись
одинаково, и форма эта — свойство слоя хранения, а не конкретного источника.
"""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any


@dataclass(frozen=True, slots=True)
class RecordMeta:
    """Ingestion metadata, отделённые от бизнес-полей префиксом `_` (инвариант 3)."""

    source: str
    run_id: str
    ingested_at: datetime
    ingestion_date: date
    observed_date: date
    is_backfill: bool


def build_record(
    payload: Mapping[str, Any], *, source_id: str, source_url: str, meta: RecordMeta
) -> dict[str, Any]:
    """Бизнес-поля как у источника плюс метаданные и сырой payload целиком.

    `date_modify` — поле источника, когда вакансия менялась.
    `_observed_date` — дата, когда мы её увидели. Для backfill это разные вещи:
    источник отдаёт актуальный срез, поэтому прогон за прошлую дату возвращает
    то, что дожило до сегодня, а не состояние рынка на тот день.
    """
    record = dict(payload)
    record["_source"] = meta.source
    record["_source_id"] = source_id
    record["_source_url"] = source_url
    record["_ingested_at"] = meta.ingested_at.astimezone(UTC).isoformat()
    record["_ingestion_date"] = meta.ingestion_date.isoformat()
    record["_observed_date"] = meta.observed_date.isoformat()
    record["_is_backfill"] = meta.is_backfill
    record["_run_id"] = meta.run_id
    record["_raw"] = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    return record
