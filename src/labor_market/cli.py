"""CLI платформы."""

import asyncio
import json
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any, Final

import httpx
import typer

from labor_market.bronze.schema import REGIONS, VACANCIES, BronzeDataset
from labor_market.bronze.writer import ParquetPartitionWriter, RecordWriter
from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import utc_now
from labor_market.config import IngestConfig, S3Config
from labor_market.errors import LaborMarketError
from labor_market.ingest.client import RateLimiter, TrudvsemClient
from labor_market.ingest.regions import RegionRef, load_regions, write_regions
from labor_market.ingest.runner import (
    DATASET_REFERENCE,
    DATASET_VACANCIES,
    WriterFactory,
    bootstrap_regions,
    ingest_day,
)
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import Window
from labor_market.logging import configure_logging
from labor_market.storage.objectstore import ObjectStore, build_object_store
from labor_market.storage.partition import PartitionLayout, PartitionPublisher

BOOTSTRAP_WINDOW_DAYS = 3650

# Логические имена датасетов runner'а — в префиксы bronze. Runner про bronze
# не знает, соответствие живёт здесь, в точке сборки.
BRONZE_DATASETS: Final[dict[str, BronzeDataset]] = {
    DATASET_VACANCIES: VACANCIES,
    DATASET_REFERENCE: REGIONS,
}

app = typer.Typer(
    name="labor-market",
    help="Labor market data platform",
    no_args_is_help=True,
    add_completion=False,
)


@app.callback()
def main() -> None:
    """Labor market data platform."""


def _layout(s3: S3Config) -> PartitionLayout:
    return PartitionLayout(bronze_root=s3.bronze_root, tmp_root=s3.tmp_root)


def _writer_factory(
    store: ObjectStore, s3: S3Config, day: date, run_id: str, sink: list[ParquetPartitionWriter]
) -> WriterFactory:
    layout = _layout(s3)

    def factory(name: str) -> RecordWriter:
        dataset = BRONZE_DATASETS[name]
        publisher = PartitionPublisher(
            store,
            dataset=dataset.name,
            day=day,
            run_id=run_id,
            source=dataset.source,
            layout=layout,
        )
        writer = ParquetPartitionWriter(dataset, publisher, rows_per_file=s3.rows_per_file)
        sink.append(writer)
        return writer

    return factory


def _published_partitions(store: ObjectStore, s3: S3Config, day: date) -> list[str]:
    """Датасеты, у которых за дату уже стоит `_SUCCESS`."""
    layout = _layout(s3)
    return [
        dataset.name
        for dataset in BRONZE_DATASETS.values()
        if store.head(layout.marker_key(dataset.name, day)) is not None
    ]


def _build_client(
    http: httpx.AsyncClient, config: IngestConfig, stats: RunStats | None = None
) -> TrudvsemClient:
    return TrudvsemClient(
        http,
        base_url=config.base_url,
        user_agent=config.user_agent,
        limiter=RateLimiter(config.max_concurrency, config.min_interval),
        max_attempts=config.max_attempts,
        max_backoff=config.max_backoff,
        stats=stats,
    )


async def _run(
    day: date,
    *,
    config: IngestConfig,
    regions: tuple[RegionRef, ...],
    factory: WriterFactory,
    run_id: str,
) -> RunStats:
    stats = RunStats(run_id, day, started_at=utc_now())
    async with httpx.AsyncClient(timeout=httpx.Timeout(config.request_timeout)) as http:
        return await ingest_day(
            day,
            client=_build_client(http, config, stats),
            writer_factory=factory,
            config=config,
            regions=regions,
            stats=stats,
        )


@app.command()
def ingest(
    day: Annotated[
        datetime,
        typer.Option("--date", formats=["%Y-%m-%d"], help="Дата изменения, таймзона источника"),
    ],
    rate: Annotated[float, typer.Option("--rate", help="Запросов в секунду")] = 5.0,
    max_depth: Annotated[int, typer.Option("--max-depth", help="Предел разбиения окна")] = 12,
    regions_path: Annotated[
        Path | None, typer.Option("--regions", help="Справочник регионов (CSV)")
    ] = None,
    skip_if_exists: Annotated[
        bool,
        typer.Option(
            "--skip-if-exists/--no-skip-if-exists",
            help="Не перезаливать партицию, у которой уже есть _SUCCESS",
        ),
    ] = True,
    force: Annotated[
        bool, typer.Option("--force", help="Перезалить партицию, даже если она опубликована")
    ] = False,
    log_json: Annotated[bool | None, typer.Option("--log-json/--log-text")] = None,
) -> None:
    """Забрать вакансии trudvsem за дату и опубликовать партицию bronze.

    По умолчанию готовая партиция пропускается: ретрай Airflow и повторный
    backfill должны быть безопасны без флагов. `--force` бьёт `--skip-if-exists`.
    """
    configure_logging(json_logs=log_json)
    partition_day = day.date()
    writers: list[ParquetPartitionWriter] = []
    try:
        config = replace(IngestConfig.from_env(), requests_per_second=rate, max_depth=max_depth)
        s3 = S3Config.from_env()
        store = build_object_store(s3)

        if not force and skip_if_exists:
            published = _published_partitions(store, s3, partition_day)
            if len(published) == len(BRONZE_DATASETS):
                typer.echo(
                    json.dumps(
                        {
                            "skipped": True,
                            "date": partition_day.isoformat(),
                            "datasets": published,
                            "reason": "партиции уже опубликованы (_SUCCESS)",
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return

        regions = load_regions(regions_path or config.regions_path)
        run_id = new_run_id()
        stats = asyncio.run(
            _run(
                partition_day,
                config=config,
                regions=regions,
                factory=_writer_factory(store, s3, partition_day, run_id, writers),
                run_id=run_id,
            )
        )
    except LaborMarketError as exc:
        typer.secho(f"ingest не выполнен: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    # Пустой прогон при непустом источнике ловит сам runner: он должен успеть
    # выбросить временную партицию, а не сообщать об этом постфактум.
    summary: dict[str, Any] = {"skipped": False, **stats.as_log_kwargs()}
    summary["partitions"] = _partition_summary(writers)
    typer.echo(json.dumps(summary, ensure_ascii=False, indent=2))


def _partition_summary(writers: list[ParquetPartitionWriter]) -> list[dict[str, Any]]:
    return [
        {
            "dataset": writer.dataset.name,
            "prefix": writer.result.prefix,
            "rows": writer.result.rows,
            "files": writer.result.files,
            "partition_size_bytes": writer.result.partition_size_bytes,
            "bounds_min": writer.result.marker.get("bounds_min"),
            "bounds_max": writer.result.marker.get("bounds_max"),
        }
        for writer in writers
        if writer.result is not None
    ]


@app.command("bootstrap-regions")
def bootstrap_regions_command(
    out: Annotated[Path, typer.Option("--out", help="Куда записать справочник")] = Path(
        "data/regions.csv"
    ),
    rate: Annotated[float, typer.Option("--rate", help="Запросов в секунду")] = 5.0,
    log_json: Annotated[bool | None, typer.Option("--log-json/--log-text")] = None,
) -> None:
    """Собрать справочник регионов перебором кодов. Разовая операция: файл коммитится."""
    configure_logging(json_logs=log_json)
    try:
        config = replace(IngestConfig.from_env(), requests_per_second=rate)
        collected = asyncio.run(_bootstrap(config))
    except LaborMarketError as exc:
        typer.secho(f"bootstrap не выполнен: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    write_regions(out, (RegionRef(code, name) for code, name in collected.items()))
    typer.echo(f"{len(collected)} регионов записано в {out}")


async def _bootstrap(config: IngestConfig) -> dict[str, str]:
    # Окно намеренно широкое: регион должен попасть в справочник, даже если
    # вакансии в нём не обновлялись последние сутки.
    end = utc_now()
    start = end - timedelta(days=BOOTSTRAP_WINDOW_DAYS)
    async with httpx.AsyncClient(timeout=httpx.Timeout(config.request_timeout)) as http:
        return await bootstrap_regions(_build_client(http, config), Window(start, end))


if __name__ == "__main__":
    app()
