"""CLI платформы."""

import asyncio
import json
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Annotated

import httpx
import typer

from kz_labor.common.ids import new_run_id
from kz_labor.common.timeutils import utc_now
from kz_labor.config import IngestConfig
from kz_labor.errors import KzLaborError
from kz_labor.ingest.client import HHClient, build_limiter
from kz_labor.ingest.runner import WriterFactory, ingest_day
from kz_labor.ingest.stats import RunStats
from kz_labor.ingest.writer import JsonLinesWriter
from kz_labor.logging import configure_logging

app = typer.Typer(
    name="kz-labor",
    help="Kazakhstan labor market data platform",
    no_args_is_help=True,
    add_completion=False,
)


@app.callback()
def main() -> None:
    """Kazakhstan labor market data platform."""


def _writer_factory(root: Path, partition: str, run_id: str) -> WriterFactory:
    def factory(dataset: str) -> JsonLinesWriter:
        return JsonLinesWriter(root, dataset, partition, run_id)

    return factory


async def _run(day: date, *, out: Path, config: IngestConfig, fetch_details: bool) -> RunStats:
    stats = RunStats(new_run_id(), day, started_at=utc_now())
    async with httpx.AsyncClient(timeout=httpx.Timeout(config.request_timeout)) as http:
        client = HHClient(
            http,
            base_url=config.base_url,
            user_agent=config.user_agent,
            limiter=build_limiter(config.max_concurrency, config.min_interval),
            max_attempts=config.max_attempts,
            max_backoff=config.max_backoff,
            stats=stats,
        )
        return await ingest_day(
            day,
            client=client,
            writer_factory=_writer_factory(out, day.isoformat(), stats.run_id),
            config=config,
            stats=stats,
            fetch_details=fetch_details,
        )


@app.command()
def ingest(
    day: Annotated[
        datetime,
        typer.Option("--date", formats=["%Y-%m-%d"], help="Дата публикации, Asia/Almaty"),
    ],
    out: Annotated[Path, typer.Option("--out", help="Каталог для JSON Lines")] = Path("./data"),
    rate: Annotated[float, typer.Option("--rate", help="Запросов в секунду")] = 5.0,
    details: Annotated[
        bool, typer.Option("--details/--no-details", help="Тянуть карточки вакансий")
    ] = True,
    max_depth: Annotated[int, typer.Option("--max-depth", help="Предел разбиения окна")] = 12,
    log_json: Annotated[bool | None, typer.Option("--log-json/--log-text")] = None,
) -> None:
    """Забрать вакансии hh за дату и записать в локальный каталог."""
    configure_logging(json_logs=log_json)
    try:
        config = replace(IngestConfig.from_env(), requests_per_second=rate, max_depth=max_depth)
        stats = asyncio.run(_run(day.date(), out=out, config=config, fetch_details=details))
    except KzLaborError as exc:
        typer.secho(f"ingest не выполнен: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=1) from exc

    typer.echo(json.dumps(stats.as_log_kwargs(), ensure_ascii=False, indent=2))
    if stats.records_written == 0:
        typer.secho("не записано ни одной вакансии", fg=typer.colors.RED, err=True)
        raise typer.Exit(code=2)


if __name__ == "__main__":
    app()
