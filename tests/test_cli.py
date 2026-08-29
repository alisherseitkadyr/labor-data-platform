"""CLI целиком: от аргументов до файлов на диске. Сети нет — respx."""

import json
from pathlib import Path
from typing import Any

import httpx
import respx
from typer.testing import CliRunner

from labor_market.cli import app
from tests.ingest.factories import BASE_URL, response, vacancy

runner = CliRunner()


def env(regions_csv: Path) -> dict[str, str]:
    return {
        "TRUDVSEM_USER_AGENT": "labor-market-tests/0.1",
        "TRUDVSEM_BASE_URL": BASE_URL,
        "TRUDVSEM_REGIONS_PATH": str(regions_csv),
    }


@respx.mock
def test_ingest_writes_partition_and_prints_stats(tmp_path: Path, regions_csv: Path):
    respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a")], total=1))
    )
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path), "--rate", "0", "--log-json"],
        env=env(regions_csv),
    )

    assert result.exit_code == 0, result.output
    # Логи ушли в stderr, в stdout только сводка.
    summary: dict[str, Any] = json.loads(result.stdout)
    assert summary["records_written"] == 1
    assert len(list((tmp_path / "vacancies" / "dt=2026-08-27").glob("part-*.jsonl"))) == 1


@respx.mock
def test_empty_response_with_nonzero_total_exits_with_error(tmp_path: Path, regions_csv: Path):
    """Проверку делает runner, CLI лишь показывает его ошибку."""
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=900)))
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path), "--rate", "0"],
        env=env(regions_csv),
    )
    assert result.exit_code == 1
    assert "не отдал ни одной" in result.stderr


@respx.mock
def test_genuinely_empty_day_succeeds(tmp_path: Path, regions_csv: Path):
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=0)))
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path), "--rate", "0", "--log-json"],
        env=env(regions_csv),
    )
    assert result.exit_code == 0, result.output


def test_missing_user_agent_fails_loudly(tmp_path: Path, regions_csv: Path):
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path)],
        env=env(regions_csv) | {"TRUDVSEM_USER_AGENT": ""},
    )
    assert result.exit_code == 1


def test_missing_regions_seed_fails_loudly(tmp_path: Path, regions_csv: Path):
    result = runner.invoke(
        app,
        [
            "ingest",
            "--date",
            "2026-08-27",
            "--out",
            str(tmp_path),
            "--regions",
            str(tmp_path / "no.csv"),
        ],
        env=env(regions_csv),
    )
    assert result.exit_code == 1
    assert "bootstrap-regions" in result.stderr
