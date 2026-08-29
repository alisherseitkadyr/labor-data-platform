"""CLI целиком: от аргументов до объектов в хранилище. Сети нет — respx."""

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from typer.testing import CliRunner

from labor_market import cli
from labor_market.cli import app
from labor_market.config import S3Config
from tests.fakes import FakeObjectStore
from tests.ingest.factories import BASE_URL, response, vacancy

runner = CliRunner()

VACANCIES_PREFIX = "bronze/trudvsem_vacancies/dt=2026-08-27/"
REGIONS_PREFIX = "bronze/trudvsem_regions/dt=2026-08-27/"


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> FakeObjectStore:
    """MinIO подменяется целиком: тесты CLI не поднимают инфраструктуру."""
    fake = FakeObjectStore()
    monkeypatch.setattr(cli, "build_object_store", lambda _config: fake)
    return fake


def env(regions_csv: Path) -> dict[str, str]:
    return {
        "TRUDVSEM_USER_AGENT": "labor-market-tests/0.1",
        "TRUDVSEM_BASE_URL": BASE_URL,
        "TRUDVSEM_REGIONS_PATH": str(regions_csv),
        "S3_BUCKET": "kz-labor",
        "S3_ENDPOINT_URL": "http://minio.invalid:9000",
    }


def invoke(regions_csv: Path, *args: str) -> Any:
    return runner.invoke(
        app, ["ingest", "--date", "2026-08-27", "--rate", "0", *args], env=env(regions_csv)
    )


def publish_one(store: FakeObjectStore, regions_csv: Path) -> None:
    respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a")], total=1))
    )
    assert invoke(regions_csv, "--log-json").exit_code == 0
    assert store.head(VACANCIES_PREFIX + "_SUCCESS") is not None


@respx.mock
def test_ingest_publishes_both_partitions_and_prints_stats(
    store: FakeObjectStore, regions_csv: Path
):
    respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a")], total=1))
    )
    result = invoke(regions_csv, "--log-json")

    assert result.exit_code == 0, result.output
    # Логи ушли в stderr, в stdout только сводка.
    summary: dict[str, Any] = json.loads(result.stdout)
    assert summary["records_written"] == 1
    assert summary["skipped"] is False
    published = {item["dataset"]: item for item in summary["partitions"]}
    assert published["trudvsem_vacancies"]["rows"] == 1
    assert published["trudvsem_vacancies"]["partition_size_bytes"] > 0
    assert store.head(VACANCIES_PREFIX + "_SUCCESS") is not None
    assert store.head(REGIONS_PREFIX + "_SUCCESS") is not None
    assert store.keys("_tmp/") == []


@respx.mock
def test_second_run_skips_published_partition_without_flags(
    store: FakeObjectStore, regions_csv: Path
):
    """Ретрай Airflow и повторный backfill безопасны без флагов."""
    publish_one(store, regions_csv)
    first_marker = store.objects[VACANCIES_PREFIX + "_SUCCESS"]

    # Источник отвечал бы ошибкой — но до HTTP дело не доходит.
    respx.get(BASE_URL).mock(return_value=httpx.Response(500))
    result = invoke(regions_csv)

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["skipped"] is True
    assert store.objects[VACANCIES_PREFIX + "_SUCCESS"] == first_marker


@respx.mock
def test_force_republishes_the_partition(store: FakeObjectStore, regions_csv: Path):
    publish_one(store, regions_csv)
    first_run = json.loads(store.objects[VACANCIES_PREFIX + "_SUCCESS"])["run_id"]

    respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a"), vacancy("b")], total=2))
    )
    result = invoke(regions_csv, "--force", "--log-json")

    assert result.exit_code == 0, result.output
    marker = json.loads(store.objects[VACANCIES_PREFIX + "_SUCCESS"])
    assert marker["run_id"] != first_run
    # Инвариант 1: партиция заменена целиком, а не дополнена.
    assert marker["rows"] == 2


@respx.mock
def test_no_skip_if_exists_refetches(store: FakeObjectStore, regions_csv: Path):
    publish_one(store, regions_csv)
    respx.get(BASE_URL).mock(
        return_value=httpx.Response(200, json=response([vacancy("a")], total=1))
    )
    result = invoke(regions_csv, "--no-skip-if-exists", "--log-json")

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["skipped"] is False


@respx.mock
def test_empty_response_with_nonzero_total_exits_with_error(
    store: FakeObjectStore, regions_csv: Path
):
    """Проверку делает runner, CLI лишь показывает его ошибку."""
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=900)))
    result = invoke(regions_csv)

    assert result.exit_code == 1
    assert "не отдал ни одной" in result.stderr
    # Ничего не опубликовано: маркера нет, мусора в _tmp тоже.
    assert store.keys("bronze/") == []
    assert store.keys("_tmp/") == []


@respx.mock
def test_genuinely_empty_day_publishes_an_empty_partition(
    store: FakeObjectStore, regions_csv: Path
):
    respx.get(BASE_URL).mock(return_value=httpx.Response(200, json=response([], total=0)))
    result = invoke(regions_csv, "--log-json")

    assert result.exit_code == 0, result.output
    assert json.loads(store.objects[VACANCIES_PREFIX + "_SUCCESS"])["rows"] == 0


@pytest.mark.usefixtures("store")
def test_missing_user_agent_fails_loudly(regions_csv: Path):
    result = runner.invoke(
        app,
        ["ingest", "--date", "2026-08-27"],
        env=env(regions_csv) | {"TRUDVSEM_USER_AGENT": ""},
    )
    assert result.exit_code == 1


@pytest.mark.usefixtures("store")
def test_missing_regions_seed_fails_loudly(regions_csv: Path, tmp_path: Path):
    result = invoke(regions_csv, "--regions", str(tmp_path / "no.csv"))

    assert result.exit_code == 1
    assert "bootstrap-regions" in result.stderr


def test_s3_config_reads_endpoint_and_bucket_from_env():
    config = S3Config.from_env(
        {"S3_BUCKET": "kz-labor", "S3_ENDPOINT_URL": "http://localhost:9000"}
    )
    assert (config.bucket, config.endpoint_url) == ("kz-labor", "http://localhost:9000")
    # Пустой endpoint означает настоящий AWS, а не пустую строку в клиенте.
    assert S3Config.from_env({"S3_ENDPOINT_URL": ""}).endpoint_url is None
