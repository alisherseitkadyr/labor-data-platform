"""CLI целиком: от аргументов до файлов на диске. Сети нет — respx."""

import json
from pathlib import Path
from typing import Any

import httpx
import respx
from typer.testing import CliRunner

from kz_labor.cli import app
from tests.ingest.factories import search_response, vacancy_detail, vacancy_item

runner = CliRunner()
ENV = {"HH_USER_AGENT": "kz-labor-tests/0.1"}


def hh_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path == "/professional_roles":
        return httpx.Response(200, json={"categories": [{"id": "11", "name": "IT", "roles": []}]})
    if path.startswith("/areas/"):
        return httpx.Response(200, json={"id": "40", "name": "Казахстан", "areas": []})
    if path.startswith("/vacancies/"):
        return httpx.Response(200, json=vacancy_detail(path.rsplit("/", 1)[1]))
    return httpx.Response(200, json=search_response([vacancy_item("1")], found=1))


@respx.mock
def test_ingest_writes_partition_and_prints_stats(tmp_path: Path):
    respx.route(host="api.hh.ru").mock(side_effect=hh_handler)
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path), "--rate", "0", "--log-json"],
        env=ENV,
    )

    assert result.exit_code == 0, result.output
    # Логи ушли в stderr, в stdout только сводка.
    summary: dict[str, Any] = json.loads(result.stdout)
    assert summary["records_written"] == 1
    partition = tmp_path / "hh_vacancies" / "dt=2026-08-27"
    assert len(list(partition.glob("part-*.jsonl"))) == 1


@respx.mock
def test_empty_run_exits_with_error(tmp_path: Path):
    respx.route(host="api.hh.ru").mock(
        side_effect=lambda request: (
            httpx.Response(200, json=search_response([], found=0))
            if request.url.path == "/vacancies"
            else hh_handler(request)
        )
    )
    result = runner.invoke(
        app, ["ingest", "--date", "2026-08-27", "--out", str(tmp_path), "--rate", "0"], env=ENV
    )
    assert result.exit_code == 2


def test_missing_user_agent_fails_loudly(tmp_path: Path):
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27", "--out", str(tmp_path)],
        env={"HH_USER_AGENT": ""},
    )
    assert result.exit_code == 1
