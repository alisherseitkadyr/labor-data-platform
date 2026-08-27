"""Оркестрация прогона: окна → страницы → записи → файлы.

Runner не знает ни про MinIO, ни про Parquet: он пишет в RecordWriter,
который приходит снаружи.
"""

import asyncio
import json
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Final

import structlog

from kz_labor.common.ids import new_run_id
from kz_labor.common.timeutils import day_bounds, today_almaty, utc_now
from kz_labor.config import IngestConfig
from kz_labor.ingest.client import DetailPage, HHClient, Reference, SearchPage, chunked
from kz_labor.ingest.stats import RunStats
from kz_labor.ingest.window import MAX_RESULTS, Action, Window, decide
from kz_labor.ingest.writer import RecordWriter

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

DATASET_VACANCIES: Final = "hh_vacancies"
DATASET_DETAILS: Final = "hh_vacancy_details"
DATASET_REFERENCE: Final = "hh_reference"

PER_PAGE: Final = 100
DETAIL_BATCH: Final = 50

WriterFactory = Callable[[str], RecordWriter]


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

    `published_at` — поле источника, дата публикации вакансии.
    `_observed_date` — дата, когда мы её увидели. Для backfill это разные вещи:
    hh отдаёт только открытые вакансии, поэтому прогон за прошлую дату
    возвращает не снимок рынка на тот день, а то, что дожило до сегодня.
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


async def ingest_day(
    day: date,
    *,
    client: HHClient,
    writer_factory: WriterFactory,
    config: IngestConfig,
    stats: RunStats | None = None,
    fetch_details: bool = True,
    now: datetime | None = None,
) -> RunStats:
    """Забрать вакансии, опубликованные в сутки `day` по Алматы."""
    moment = now or utc_now()
    observed = today_almaty(moment)
    run_stats = stats or RunStats(new_run_id(moment), day, started_at=moment)
    meta = RecordMeta(
        source="hh",
        run_id=run_stats.run_id,
        ingested_at=moment,
        ingestion_date=day,
        observed_date=observed,
        is_backfill=day != observed,
    )

    writers = {
        name: writer_factory(name)
        for name in (DATASET_VACANCIES, DATASET_DETAILS, DATASET_REFERENCE)
    }
    log.info("ingest.start", run_id=meta.run_id, date=day.isoformat(), backfill=meta.is_backfill)
    try:
        async with asyncio.timeout(config.run_timeout):
            roles = await client.professional_roles()
            areas = await client.areas(config.area_id)
            _write_reference(writers[DATASET_REFERENCE], (roles, areas), meta, run_stats)

            seen = await _walk_windows(
                day,
                client=client,
                config=config,
                roles=roles,
                areas=areas,
                writer=writers[DATASET_VACANCIES],
                meta=meta,
                stats=run_stats,
            )
            if fetch_details and seen:
                await _fetch_details(
                    seen,
                    client=client,
                    writer=writers[DATASET_DETAILS],
                    meta=meta,
                    stats=run_stats,
                )
    finally:
        for writer in writers.values():
            writer.close()
        run_stats.finished_at = utc_now()

    log.info("ingest.finished", **run_stats.as_log_kwargs())
    return run_stats


async def _walk_windows(
    day: date,
    *,
    client: HHClient,
    config: IngestConfig,
    roles: Reference,
    areas: Reference,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
) -> list[str]:
    """Обойти сутки окнами, разбивая те, что не влезают в лимит выдачи."""
    start, end = day_bounds(day)
    queue: deque[Window] = deque([Window(start, end)])
    seen: dict[str, None] = {}

    while queue:
        window = queue.popleft()
        first = await client.search(window, page=0, default_area=config.area_id)
        stats.pages_fetched += 1
        found = first.response.found
        decision = decide(
            window, found, roles=roles.ids, areas=areas.ids, max_depth=config.max_depth
        )
        log.info(
            "ingest.window",
            window=window.label,
            depth=window.depth,
            found=found,
            action=decision.action.value,
        )

        if decision.action not in (Action.FETCH, Action.REPORT_LOSS):
            stats.splits[decision.action] += 1
            queue.extend(decision.windows)
            continue

        if decision.action is Action.REPORT_LOSS:
            # Дробить больше нечем — забираем доступные 2000 и честно считаем потерю.
            stats.record_loss(window.label, found, MAX_RESULTS)
            log.warning("ingest.window.loss", window=window.label, found=found)

        stats.windows_processed += 1
        await _drain_window(
            window,
            first_page=first,
            client=client,
            config=config,
            writer=writer,
            meta=meta,
            stats=stats,
            seen=seen,
        )
    return list(seen)


async def _drain_window(
    window: Window,
    *,
    first_page: SearchPage,
    client: HHClient,
    config: IngestConfig,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
) -> None:
    """Выкачать все доступные страницы окна и записать их."""
    _write_items(first_page.raw_items, writer=writer, meta=meta, stats=stats, seen=seen)
    # page * per_page <= 2000 — жёсткий предел источника, дальше он отвечает 400.
    last_page = min(first_page.response.pages, MAX_RESULTS // PER_PAGE)
    for page in range(1, last_page):
        following = await client.search(window, page=page, default_area=config.area_id)
        stats.pages_fetched += 1
        _write_items(following.raw_items, writer=writer, meta=meta, stats=stats, seen=seen)


def _write_items(
    items: list[dict[str, Any]],
    *,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
) -> None:
    for item in items:
        stats.records_fetched += 1
        source_id = str(item["id"])
        if source_id in seen:
            # Одна вакансия попадает в несколько окон после разбиения — это ожидаемо.
            stats.duplicates += 1
            continue
        seen[source_id] = None
        writer.write(
            build_record(
                item,
                source_id=source_id,
                source_url=str(item.get("alternate_url") or item.get("url") or ""),
                meta=meta,
            )
        )
        stats.records_written += 1


async def _fetch_details(
    source_ids: list[str],
    *,
    client: HHClient,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
) -> None:
    """Карточки только для новых id: описание и key_skills стоят по запросу на вакансию."""
    log.info("ingest.details.start", count=len(source_ids))
    for batch in chunked(source_ids, DETAIL_BATCH):
        results = await asyncio.gather(
            *(client.vacancy(source_id) for source_id in batch), return_exceptions=True
        )
        for source_id, result in zip(batch, results, strict=True):
            if isinstance(result, DetailPage):
                writer.write(
                    build_record(
                        result.raw,
                        source_id=source_id,
                        source_url=str(result.raw.get("alternate_url") or ""),
                        meta=meta,
                    )
                )
                stats.details_fetched += 1
            else:
                stats.details_failed += 1
                log.warning("ingest.details.failed", source_id=source_id, error=str(result))


def _write_reference(
    writer: RecordWriter, references: tuple[Reference, ...], meta: RecordMeta, stats: RunStats
) -> None:
    """Справочники нужны фазе 3 для dim-таблиц, поэтому едут в bronze как датасет."""
    for reference in references:
        for row in reference.rows:
            writer.write(
                build_record(
                    {**row, "_reference_kind": reference.kind},
                    source_id=f"{reference.kind}:{row.get('id')}",
                    source_url="",
                    meta=meta,
                )
            )
    log.info(
        "ingest.reference",
        kinds={reference.kind: len(reference.rows) for reference in references},
        run_id=stats.run_id,
    )
