"""Оркестрация прогона: окна → страницы → записи → файлы.

Runner не знает ни про MinIO, ни про Parquet: он пишет в RecordWriter,
который приходит снаружи.
"""

import asyncio
import json
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from typing import Any, Final

import structlog

from labor_market.bronze.writer import RecordWriter
from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import day_bounds, today_source, utc_now
from labor_market.config import IngestConfig
from labor_market.errors import IngestError, SourceUnavailableError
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
            global_total = await _walk_windows(
                day,
                client=client,
                config=config,
                regions=regions,
                writer=writers[DATASET_VACANCIES],
                meta=meta,
                stats=run_stats,
            )
            _raise_if_empty(run_stats, global_total)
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
        _publish_all(writers.values())
    finally:
        run_stats.finished_at = utc_now()

    log.info("ingest.finished", **run_stats.as_log_kwargs())
    return run_stats


def _publish_all(writers: Iterable[RecordWriter]) -> None:
    """Опубликовать собранные датасеты.

    Публикация каждого атомарна по отдельности, но если она сорвалась на одном,
    остальные не должны оставить после себя стейджинг: их данные уже неактуальны.
    """
    pending = list(writers)
    while pending:
        writer = pending.pop(0)
        try:
            writer.close()
        except BaseException:
            for rest in pending:
                rest.discard()
            raise


async def _walk_windows(
    day: date,
    *,
    client: TrudvsemClient,
    config: IngestConfig,
    regions: Sequence[RegionRef],
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
) -> int | None:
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
            config=config,
            writer=writer,
            meta=meta,
            stats=stats,
            seen=seen,
        )

    _check_region_coverage(global_total, region_totals, stats)
    return global_total


async def _drain_window(
    window: Window,
    *,
    first_page: SearchPage,
    total: int,
    client: TrudvsemClient,
    config: IngestConfig,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
) -> None:
    """Выкачать все страницы окна и сверить результат с зафиксированным total.

    Страницы качаются параллельно: total уже зафиксирован, значит их число
    известно заранее и порядок не важен. Записываются они по возрастанию
    offset, чтобы файл партиции не зависел от того, кто ответил первым.
    """
    window_seen: set[str] = set()
    _write_vacancies(
        first_page.raw_vacancies,
        writer=writer,
        meta=meta,
        stats=stats,
        seen=seen,
        window_seen=window_seen,
    )

    offsets = range(1, pages_for(total))
    batch_size = max(config.max_concurrency, 1)
    for start in range(0, len(offsets), batch_size):
        batch = offsets[start : start + batch_size]
        for page in await _fetch_pages(client, window, batch):
            stats.pages_fetched += 1
            if page.total != total:
                stats.total_drift += 1
                log.info("ingest.total_drift", window=window.label, fixed=total, seen=page.total)
            _write_vacancies(
                page.raw_vacancies,
                writer=writer,
                meta=meta,
                stats=stats,
                seen=seen,
                window_seen=window_seen,
            )

    _check_window_total(window, total, len(window_seen), stats)


async def _fetch_pages(
    client: TrudvsemClient, window: Window, offsets: Sequence[int]
) -> list[SearchPage]:
    """Забрать несколько страниц разом. Темп держит RateLimiter внутри клиента.

    `return_exceptions=True` здесь не глушит ошибки, а наоборот: без него первое
    исключение улетает наружу, пока остальные задачи ещё бегут, и их падения
    оседают в «Task exception was never retrieved».
    """
    results = await asyncio.gather(
        *(client.search(window, offset=offset) for offset in offsets), return_exceptions=True
    )
    pages: list[SearchPage] = []
    for result in results:
        if isinstance(result, BaseException):
            raise result
        pages.append(result)
    return pages


def _check_window_total(window: Window, total: int, unique: int, stats: RunStats) -> None:
    """Сверить, сколько уникальных записей окно реально отдало.

    Недобор означает, что индекс источника сдвинулся между страницами и часть
    записей уехала на уже прочитанную страницу — молча потерянные строки.
    Перебор — что источник отдал больше, чем обещал: тоже сигнал о нестабильном
    индексе, но данные при этом не теряются.
    """
    expected = min(total, MAX_RESULTS)
    if unique < expected:
        stats.record_loss(f"{window.label} недобор", expected, unique)
        log.warning(
            "ingest.window.undercount", window=window.label, expected=expected, written=unique
        )
    elif unique > expected:
        stats.records_over_total += unique - expected
        log.info("ingest.window.overcount", window=window.label, expected=expected, written=unique)


def _write_vacancies(
    vacancies: list[dict[str, Any]],
    *,
    writer: RecordWriter,
    meta: RecordMeta,
    stats: RunStats,
    seen: dict[str, None],
    window_seen: set[str],
) -> None:
    for vacancy in vacancies:
        stats.records_fetched += 1
        source_id = str(vacancy["id"])
        if source_id in window_seen:
            # Дубль внутри окна — источник переставил запись между страницами.
            stats.duplicates_within_window += 1
            continue
        window_seen.add(source_id)
        if source_id in seen:
            # Дубль между окнами — перекрытие границ разбиения.
            stats.duplicates_across_windows += 1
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
    if covered > global_total:
        # Сумма по регионам больше глобальной: значит total уплыл за время
        # прогона. Это дрейф источника, а не пропущенный регион, — в потери
        # такое писать нельзя, иначе отчёт заполняется фантомами.
        log.info(
            "ingest.region_total_drift",
            global_total=global_total,
            covered=covered,
            excess=covered - global_total,
        )
        return
    stats.record_loss(f"регионы вне справочника (покрыто {covered})", global_total, covered)
    log.warning(
        "ingest.region_coverage_mismatch",
        global_total=global_total,
        covered=covered,
        missing=global_total - covered,
        regions=len(region_totals),
    )


def _raise_if_empty(stats: RunStats, global_total: int | None) -> None:
    """Источник обещал записи, но не отдал ни одной — это сбой, а не пустой день.

    Молчаливый успех здесь опаснее падения: writer не тронет партицию, и на
    диске останутся вчерашние данные под видом сегодняшних.
    """
    if stats.records_written == 0 and (global_total or 0) > 0:
        raise SourceUnavailableError(
            f"источник заявил {global_total} записей, но не отдал ни одной"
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
