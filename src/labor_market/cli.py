"""CLI платформы."""

import asyncio
import json
from dataclasses import replace
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Annotated

import httpx
import typer

from labor_market.common.ids import new_run_id
from labor_market.common.timeutils import utc_now
from labor_market.config import IngestConfig
from labor_market.errors import LaborMarketError
from labor_market.ingest.client import RateLimiter, TrudvsemClient
from labor_market.ingest.regions import RegionRef, load_regions, write_regions
from labor_market.ingest.runner import WriterFactory, bootstrap_regions, ingest_day
from labor_market.ingest.stats import RunStats
from labor_market.ingest.window import Window
from labor_market.ingest.writer import JsonLinesWriter
from labor_market.logging import configure_logging

BOOTSTRAP_WINDOW_DAYS = 3650

app = typer.Typer(
    name="labor-market",
    help="Labor market data platform",
    no_args_is_help=True,
    add_completion=False,
)


@app.callback()
def main() -> None:
    """Labor market data platform."""


def _writer_factory(root: Path, partition: str, run_id: str) -> WriterFactory:
    def factory(dataset: str) -> JsonLinesWriter:
        return JsonLinesWriter(root, dataset, partition, run_id)

    return factory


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
    day: date, *, out: Path, config: IngestConfig, regions: tuple[RegionRef, ...]
) -> RunStats:
    stats = RunStats(new_run_id(), day, started_at=utc_now())
    async with httpx.AsyncClient(timeout=httpx.Timeout(config.request_timeout)) as http:
        return await ingest_day(
            day,
            client=_build_client(http, config, stats),
            writer_factory=_writer_factory(out, day.isoformat(), stats.run_id),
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
    out: Annotated[Path, typer.Option("--out", help="Каталог для JSON Lines")] = Path("./data"),
    rate: Annotated[float, typer.Option("--rate", help="Запросов в секунду")] = 5.0,
    max_depth: Annotated[int, typer.Option("--max-depth", help="Предел разбиения окна")] = 12,
    regions_path: Annotated[
        Path | None, typer.Option("--regions", help="Справочник регионов (CSV)")
    ] = None,
    log_json: Annotated[bool | None, typer.Option("--log-json/--log-text")] = None,
) -> None:
    """Забрать вакансии trudvsem за дату и записать в локальный каталог."""
    configure_logging(json_logs=log_json)
    try:
        config = replace(IngestConfig.from_env(), requests_per_second=rate, max_depth=max_depth)
        regions = load_regions(regions_path or config.regions_path)
        stats = asyncio.run(_run(day.date(), out=out, config=config, regions=regions))
    except LaborMarketError as exc:
        typer.secho(f"ingest не выполнен: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(json.dumps(stats.as_log_kwargs(), ensure_ascii=False, indent=2))
    if stats.records_written == 0:
        typer.secho("не записано ни одной вакансии", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)


@app.command("bootstrap-regions")
def bootstrap_regions_command(
    out: Annotated[Path, typer.Option("--out", help="Куда записать справочник")] = Path(
        "data/regions.csv"
    ),
    rate: Annotated[float, typer.Option("--rate", help="Запросов в секунду")] = 5.0,
    log_json: Annotated[bool | None, typer.Option("--log-json/--log-text")] = None,
) -> None:
    """Собрать справочник регионов из ленты. Разовая операция: дальше файл коммитится."""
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
