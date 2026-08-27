"""JsonLinesWriter: партиция заменяется целиком, недописанная не публикуется."""

import json
from pathlib import Path

import pytest

from kz_labor.ingest.writer import JsonLinesWriter


def partition(root: Path) -> Path:
    return root / "hh_vacancies" / "dt=2026-08-27"


def test_writes_one_json_per_line(tmp_path: Path):
    with JsonLinesWriter(tmp_path, "hh_vacancies", "2026-08-27", "run-1") as writer:
        writer.write({"id": "1", "name": "Инженер"})
        writer.write({"id": "2", "name": "Аналитик"})

    lines = (partition(tmp_path) / "part-run-1.jsonl").read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["id"] for line in lines] == ["1", "2"]
    # Кириллица остаётся читаемой, а не И...
    assert "Инженер" in lines[0]


def test_rerun_replaces_partition_instead_of_appending(tmp_path: Path):
    for run_id in ("run-1", "run-2"):
        with JsonLinesWriter(tmp_path, "hh_vacancies", "2026-08-27", run_id) as writer:
            writer.write({"id": "1"})

    files = sorted(partition(tmp_path).glob("part-*.jsonl"))
    assert [file.name for file in files] == ["part-run-2.jsonl"]
    assert len(files[0].read_text().splitlines()) == 1


def test_failed_run_leaves_no_partial_file(tmp_path: Path):
    with (  # noqa: PT012 — падение должно случиться внутри writer'а
        pytest.raises(RuntimeError),
        JsonLinesWriter(tmp_path, "hh_vacancies", "2026-08-27", "run-1") as writer,
    ):
        writer.write({"id": "1"})
        raise RuntimeError("прогон упал")

    assert list(partition(tmp_path).glob("*.jsonl")) == []
    assert list(partition(tmp_path).glob(".*.tmp")) == []


def test_writer_without_writes_creates_nothing(tmp_path: Path):
    JsonLinesWriter(tmp_path, "hh_vacancies", "2026-08-27", "run-1").close()
    assert not partition(tmp_path).exists()
