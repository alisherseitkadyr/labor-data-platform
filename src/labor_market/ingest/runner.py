"""Оркестрация прогона: окна → страницы → записи → файлы.

Runner не знает ни про MinIO, ни про Parquet: он пишет в RecordWriter,
который приходит снаружи.
"""

import asyncio
import json
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from typing import Any, Final

import structlog

from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import day_bounds, today_source, utc_now
from labor_market.config import IngestConfig
from labor_market.errors import IngestError
from labor_market.ingest.client import SearchPage, TrudvsemClient
from labor_market.ingest.regions import RegionRef, codes
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import (
    MAX_RESULTS,
    Action,
    Window,
    decide,
    pages_for,
)
from labor_market.ingest.writer import RecordWriter

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

DATASET_VACANCIES: Final = "vacancies"
DATASET_REFERENCE: Final = "reference"

SOURCE: Final = "trudvsem"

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


async def ingest_day(
    day: date,
    *,
    client: TrudvsemClient,
    writer_factory: WriterFactory,
    config: IngestConfig,
    regions: Sequence[RegionRef],
    stats: RunStats | None = None,
    now: datetime | None = None,
) -> RunStats:
    """Забрать вакансии, изменённые в сутки `day` по таймзоне источника."""
    moment = now or utc_now()
    observed = today_source(moment)
    run_stats = stats or RunStats(new_run_id(moment), day, started_at=moment)
    meta = RecordMeta(
        source=SOURCE,
        run_id=run_stats.run_id,
        ingested_at=moment,
        ingestion_date=day,
        observed_date=observed,
        is_backfill=day != observed,
    )

    writers = {name: writer_factory(name) for name in (DATASET_VACANCIES, DATASET_REFERENCE)}
    log.info(
        "ingest.start",
        run_id=meta.run_id,
        date=day.isoformat(),
        backfill=meta.is_backfill,
        regions=len(regions),
    )
    try:
        async with asyncio.timeout(config.run_timeout):
            _write_reference(writers[DATASET_REFERENCE], regions, meta)
            await _walk_windows(
                day,
                client=client,
                config=config,
                regions=regions,
                writer=writers[DATASET_VACANCIES],
                meta=meta,
                stats=run_stats,
            )
    except TimeoutError as exc:
        for writer in writers.values():
            writer.discard()
        raise IngestError(
            f"прогон не уложился в {config.run_timeout:.0f} с "
            f"(записано {run_stats.records_written}); партиция не тронута"
        ) from exc
    except BaseException:
        # Любой сбой — партиция остаётся прежней, а не наполовину переписанной.
        for writer in writers.values():
            writer.discard()
        raise
    else:
        for writer in writers.values():
            writer.close()
    finally:
        run_stats.finished_at = utc_now()

    log.info("ingest.finished", **run_stats.as_log_kwargs())
    return run_stats


async def _walk_windows(
    day: date,
    *,
    client: TrudvsemClient,
    config: IngestConfig,
    regions: Sequence[RegionRef],
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
) -> None:
    """Обойти сутки окнами, разбивая те, что не влезают в потолок выдачи."""
    start, end = day_bounds(day)
    root = Window(start, end)
    queue: deque[Window] = deque([root])
    seen: dict[str, None] = {}
    region_totals: dict[str, int] = {}
    global_total: int | None = None

    while queue:
        window = queue.popleft()
        first = await client.search(window, offset=0)
        stats.pages_fetched += 1
        # meta.total фиксируется здесь и дальше не перечитывается: источник живой,
        # и плавающий total не должен менять план выгрузки на ходу.
        total = first.total

        if window is root:
            global_total = total
        if window.region_code is not None and window.duration == root.duration:
            region_totals[window.region_code] = total

        decision = decide(window, total, regions=codes(regions), max_depth=config.max_depth)
        log.info(
            "ingest.window",
            window=window.label,
            depth=window.depth,
            total=total,
            action=decision.action.value,
        )

        if decision.action not in (Action.FETCH, Action.REPORT_LOSS):
            stats.splits[decision.action] += 1
            queue.extend(decision.windows)
            continue

        if decision.action is Action.REPORT_LOSS:
            # Дробить больше нечем — забираем доступные 10 000 и считаем потерю.
            stats.record_loss(window.label, total, MAX_RESULTS)
            log.warning("ingest.window.loss", window=window.label, total=total)

        stats.windows_processed += 1
        await _drain_window(
            window,
            first_page=first,
            total=total,
            client=client,
            writer=writer,
            meta=meta,
            stats=stats,
            seen=seen,
        )

    _check_region_coverage(global_total, region_totals, stats)


async def _drain_window(
    window: Window,
    *,
    first_page: SearchPage,
    total: int,
    client: TrudvsemClient,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
) -> None:
    """Выкачать все доступные страницы окна и записать их."""
    _write_vacancies(first_page.raw_vacancies, writer=writer, meta=meta, stats=stats, seen=seen)
    for offset in range(1, pages_for(total)):
        page = await client.search(window, offset=offset)
        stats.pages_fetched += 1
        if page.total != total:
            stats.total_drift += 1
            log.info("ingest.total_drift", window=window.label, fixed=total, seen=page.total)
        _write_vacancies(page.raw_vacancies, writer=writer, meta=meta, stats=stats, seen=seen)


def _write_vacancies(
    vacancies: list[dict[str, Any]],
    *,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
) -> None:
    for vacancy in vacancies:
        stats.records_fetched += 1
        source_id = str(vacancy["id"])
        if source_id in seen:
            # Одна вакансия попадает в несколько окон после разбиения — это ожидаемо.
            stats.duplicates += 1
            continue
        seen[source_id] = None
        writer.write(
            build_record(
                vacancy,
                source_id=source_id,
                source_url=str(vacancy.get("vac_url") or ""),
                meta=meta,
            )
        )
        stats.records_written += 1


def _write_reference(writer: RecordWriter, regions: Sequence[RegionRef], meta: RecordMeta) -> None:
    """Справочник регионов нужен фазе 3 для dim-таблиц, поэтому едет в bronze."""
    for region in regions:
        writer.write(
            build_record(
                {
                    "region_code": region.region_code,
                    "name": region.name,
                    "_reference_kind": "region",
                },
                source_id=f"region:{region.region_code}",
                source_url="",
                meta=meta,
            )
        )


def _check_region_coverage(
    global_total: int | None, region_totals: dict[str, int], stats: RunStats
) -> None:
    """Сумма total по регионам должна сходиться с глобальным total.

    Расхождение означает, что у источника появился регион, которого нет
    в seed-файле, — его вакансии просто не выкачиваются. Это не ошибка прогона,
    но повод обновить data/regions.csv.
    """
    if global_total is None or not region_totals:
        return
    covered = sum(region_totals.values())
    if covered == global_total:
        return
    stats.record_loss(f"регионы вне справочника (покрыто {covered})", global_total, covered)
    log.warning(
        "ingest.region_coverage_mismatch",
        global_total=global_total,
        covered=covered,
        missing=global_total - covered,
        regions=len(region_totals),
    )


async def bootstrap_regions(
    client: TrudvsemClient, window: Window, *, candidates: Sequence[str] | None = None
) -> dict[str, str]:
    """Собрать справочник регионов, перебрав пространство кодов.

    Эндпоинта справочника у источника нет, а проход по ленте полноты не даёт:
    потолок выдачи — 10 000 записей, и мелкий регион в них может не попасть.
    Зато все коды имеют вид NN + 11 нулей (проверено на живой выборке), так что
    перебор 01..99 исчерпывающий: несуществующий код источник сам отсеет,
    вернув total=0. Разовая операция, результат коммитится в репозиторий.
    """
    codes_to_probe = tuple(candidates) if candidates is not None else default_candidates()
    found: dict[str, str] = {}

    async def probe(code: str) -> None:
        page = await client.search(replace(window, region_code=code), offset=0, limit=1)
        if page.total == 0:
            return
        vacancies = page.raw_vacancies
        region = (vacancies[0].get("region") or {}) if vacancies else {}
        found[code] = str(region.get("name") or "")
        log.info("bootstrap.region", region_code=code, name=found[code], total=page.total)

    await asyncio.gather(*(probe(code) for code in codes_to_probe))
    return found


def default_candidates() -> tuple[str, ...]:
    """Все коды вида NN + 11 нулей: 01..99."""
    return tuple(f"{number:02d}" + "0" * 11 for number in range(1, 100))
