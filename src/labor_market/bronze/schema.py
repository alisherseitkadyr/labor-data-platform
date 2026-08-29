"""Явные схемы Parquet для bronze.

Схема задаётся руками, а не выводится из данных. Вывод типов ломается ровно
там, где больнее всего: колонка, в которой за сутки все значения оказались
NULL, получит `null`-тип, и партиция перестанет читаться вместе с соседними.

В колонки выносятся только технические поля-скаляры. Вложенное (`addresses`,
`contact_list`, `requirement`, `category`) в колонки не разворачивается —
оно целиком лежит в `_raw` и разбирается в silver. Инвариант 3: ingestion
metadata отделены префиксом `_`.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Final

import pyarrow as pa
from pydantic import TypeAdapter

DATASET_VACANCIES: Final = "trudvsem_vacancies"
DATASET_REGIONS: Final = "trudvsem_regions"
DATASET_RATES: Final = "nbk_rates"

# Источник отдаёт даты строками разного вида ("2026-08-27", "...+0300").
# Разбираем их тем же парсером, что и pydantic-модели, чтобы правила совпадали.
_SOURCE_DATE: Final[TypeAdapter[date | None]] = TypeAdapter(date | None)
_SOURCE_TIMESTAMP: Final[TypeAdapter[datetime | None]] = TypeAdapter(datetime | None)

# Деньги — decimal, не float. Все `quant` у Нацбанка степени десяти,
# поэтому деление точное и округление ниже ничего не теряет.
RATE_PRECISION: Final = 18
RATE_SCALE: Final = 6
_RATE_QUANTUM: Final = Decimal(1).scaleb(-RATE_SCALE)

Projector = Callable[[Mapping[str, Any]], dict[str, Any]]

# Метаданные одинаковы у всех датасетов bronze.
_META_FIELDS: Final = [
    pa.field("_source", pa.string(), nullable=False),
    pa.field("_source_id", pa.string(), nullable=False),
    pa.field("_source_url", pa.string()),
    pa.field("_ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("_ingestion_date", pa.date32(), nullable=False),
    pa.field("_observed_date", pa.date32(), nullable=False),
    pa.field("_is_backfill", pa.bool_(), nullable=False),
    pa.field("_run_id", pa.string(), nullable=False),
    pa.field("_raw", pa.string(), nullable=False),
]


@dataclass(frozen=True, slots=True)
class BronzeDataset:
    """Датасет bronze: имя префикса, схема и проекция записи на колонки."""

    name: str
    source: str
    schema: pa.Schema
    project: Projector
    # Колонка, по которой в `_SUCCESS` пишутся границы партиции.
    bounds_column: str | None = None


VACANCIES_SCHEMA: Final = pa.schema(
    [
        pa.field("id", pa.string(), nullable=False),
        pa.field("source", pa.string()),
        pa.field("creation_date", pa.date32()),
        pa.field("date_modify", pa.timestamp("us", tz="UTC")),
        pa.field("region_code", pa.string()),
        pa.field("region_name", pa.string()),
        pa.field("company_name", pa.string()),
        pa.field("company_inn", pa.string()),
        pa.field("salary", pa.string()),
        pa.field("salary_min", pa.int64()),
        pa.field("currency", pa.string()),
        pa.field("salary_max", pa.int64()),
        pa.field("job_name", pa.string()),
        pa.field("schedule", pa.string()),
        pa.field("qualification", pa.string()),
        pa.field("vac_url", pa.string()),
        *_META_FIELDS,
    ]
)

REGIONS_SCHEMA: Final = pa.schema(
    [
        pa.field("region_code", pa.string(), nullable=False),
        pa.field("name", pa.string()),
        pa.field("reference_kind", pa.string(), nullable=False),
        *_META_FIELDS,
    ]
)


def project_vacancy(record: Mapping[str, Any]) -> dict[str, Any]:
    """Развернуть запись вакансии на колонки схемы."""
    region = _mapping(record.get("region"))
    company = _mapping(record.get("company"))
    return {
        "id": str(record["id"]),
        "source": _text(record.get("source")),
        "creation_date": _SOURCE_DATE.validate_python(record.get("creation-date")),
        "date_modify": _timestamp(record.get("date_modify")),
        "region_code": _text(region.get("region_code")),
        "region_name": _text(region.get("name")),
        "company_name": _text(company.get("name")),
        "company_inn": _text(company.get("inn")),
        "salary": _text(record.get("salary")),
        "salary_min": _integer(record.get("salary_min")),
        # Инвариант 5: конвертация идёт по курсу на дату публикации, значит
        # валюта обязана быть колонкой, а не разбираться из `_raw` в silver.
        "currency": _text(record.get("currency")),
        "salary_max": _integer(record.get("salary_max")),
        "job_name": _text(record.get("job-name")),
        "schedule": _text(record.get("schedule")),
        "qualification": _text(record.get("qualification")),
        "vac_url": _text(record.get("vac_url")),
        **project_meta(record),
    }


def project_region(record: Mapping[str, Any]) -> dict[str, Any]:
    """Развернуть строку справочника регионов на колонки схемы."""
    return {
        "region_code": str(record["region_code"]),
        "name": _text(record.get("name")),
        "reference_kind": str(record.get("_reference_kind") or "region"),
        **project_meta(record),
    }


def project_meta(record: Mapping[str, Any]) -> dict[str, Any]:
    """Метаданные ingestion. Строки собраны нами же, поэтому парсим строго."""
    return {
        "_source": str(record["_source"]),
        "_source_id": str(record["_source_id"]),
        "_source_url": _text(record.get("_source_url")),
        "_ingested_at": datetime.fromisoformat(str(record["_ingested_at"])),
        "_ingestion_date": date.fromisoformat(str(record["_ingestion_date"])),
        "_observed_date": date.fromisoformat(str(record["_observed_date"])),
        "_is_backfill": bool(record["_is_backfill"]),
        "_run_id": str(record["_run_id"]),
        "_raw": str(record["_raw"]),
    }


VACANCIES: Final = BronzeDataset(
    name=DATASET_VACANCIES,
    source="trudvsem",
    schema=VACANCIES_SCHEMA,
    project=project_vacancy,
    bounds_column="date_modify",
)

RATES_SCHEMA: Final = pa.schema(
    [
        pa.field("rate_date", pa.date32(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("rate_to_kzt", pa.decimal128(RATE_PRECISION, RATE_SCALE), nullable=False),
        # Имя с суффиксом намеренное: это вывод ingest, а не факт источника,
        # и в silver это должно быть видно по имени колонки.
        pa.field("is_carried_forward_heuristic", pa.bool_(), nullable=False),
        # Сырые поля фида рядом с посчитанными: silver может пересчитать сам.
        pa.field("rate_raw", pa.decimal128(RATE_PRECISION, RATE_SCALE), nullable=False),
        pa.field("quant", pa.int32(), nullable=False),
        # `index` и `change` — ключевые слова и просто мутные имена в SQL.
        pa.field("rate_index", pa.string()),
        pa.field("rate_change", pa.decimal128(RATE_PRECISION, RATE_SCALE)),
        pa.field("fullname", pa.string()),
        *_META_FIELDS,
    ]
)


def project_rate(record: Mapping[str, Any]) -> dict[str, Any]:
    """Развернуть курс на колонки схемы."""
    return {
        "rate_date": date.fromisoformat(str(record["rate_date"])),
        "currency": str(record["title"]),
        "rate_to_kzt": _rate(record["rate_to_kzt"]),
        "is_carried_forward_heuristic": bool(record["is_carried_forward_heuristic"]),
        "rate_raw": _rate(record["description"]),
        "quant": int(record["quant"]),
        "rate_index": _text(record.get("index")) or None,
        "rate_change": None if record.get("change") is None else _rate(record["change"]),
        "fullname": _text(record.get("fullname")),
        **project_meta(record),
    }


REGIONS: Final = BronzeDataset(
    name=DATASET_REGIONS,
    source="trudvsem",
    schema=REGIONS_SCHEMA,
    project=project_region,
)


RATES: Final = BronzeDataset(
    name=DATASET_RATES,
    source="nbk",
    schema=RATES_SCHEMA,
    project=project_rate,
    bounds_column="rate_date",
)


def _rate(value: Any) -> Decimal:
    """Курс в Decimal нужной шкалы. Float здесь запрещён — это деньги."""
    return Decimal(str(value)).quantize(_RATE_QUANTUM)


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _text(value: Any) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else str(value)


def _integer(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    try:
        return int(str(value).strip())
    except ValueError:
        # Источник положил в числовое поле что-то нечисловое: колонка остаётся
        # пустой, но исходное значение целиком лежит в `_raw`.
        return None


def _timestamp(value: Any) -> datetime | None:
    moment = _SOURCE_TIMESTAMP.validate_python(value)
    if moment is None:
        return None
    # Naive быть не должно — источник отдаёт смещение, — но если вдруг,
    # молча выдать за UTC хуже, чем упасть: инвариант 4 держится на смещении.
    if moment.tzinfo is None:
        raise ValueError(f"date_modify без таймзоны: {value!r}")
    return moment
