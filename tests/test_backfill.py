"""scripts/backfill.sh: диапазон, продолжение после падения, код выхода.

CLI подменяется заглушкой через LABOR_MARKET_CMD — ни сети, ни MinIO.
"""

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "backfill.sh"

# Заглушка CLI: печатает сводку и падает на датах из FAIL_DATES.
STUB = """#!/usr/bin/env bash
all_args="$*"
command=$1
shift
date=""
while [[ $# -gt 0 ]]; do
  [[ $1 == --date ]] && date=$2
  shift
done
echo "$command $date | $all_args" >> "$CALL_LOG"
for bad in $FAIL_DATES; do
  if [[ $date == "$bad" ]]; then
    echo "источник недоступен" >&2
    exit 1
  fi
done
for done_date in $SKIP_DATES; do
  if [[ $date == "$done_date" ]]; then
    echo '{ "skipped": true }'
    exit 0
  fi
done
echo '{ "records_written": 7, "currencies": 7 }'
"""


@pytest.fixture
def stub(tmp_path: Path) -> Path:
    path = tmp_path / "labor-market-stub"
    path.write_text(STUB, encoding="utf-8")
    path.chmod(0o755)
    return path


def run(
    stub: Path,
    tmp_path: Path,
    *,
    start: str,
    end: str,
    targets: str = "ingest",
    fail: str = "",
    skip: str = "",
    flags: str = "",
) -> subprocess.CompletedProcess[str]:
    calls = tmp_path / "calls.log"
    calls.touch()
    env = os.environ | {
        "LABOR_MARKET_CMD": str(stub),
        "CALL_LOG": str(calls),
        "FAIL_DATES": fail,
        "SKIP_DATES": skip,
        "START": start,
        "END": end,
        "TARGETS": targets,
        "FLAGS": flags,
    }
    result = subprocess.run(  # noqa: S603 — запускается наш же скрипт
        ["/usr/bin/env", "bash", str(SCRIPT)],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    result.stdout += "\n--- calls ---\n" + calls.read_text(encoding="utf-8")
    return result


def calls(result: subprocess.CompletedProcess[str]) -> list[str]:
    _, _, tail = result.stdout.partition("--- calls ---\n")
    return [line for line in tail.splitlines() if line.strip()]


def test_walks_the_whole_range_inclusive(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-31")

    assert result.returncode == 0, result.stderr
    assert [line.split()[1] for line in calls(result)] == [
        "2026-07-28",
        "2026-07-29",
        "2026-07-30",
        "2026-07-31",
    ]


def test_single_day_range(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-28")

    assert result.returncode == 0
    assert len(calls(result)) == 1


def test_crosses_a_month_boundary(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-30", end="2026-08-02")

    assert [line.split()[1] for line in calls(result)] == [
        "2026-07-30",
        "2026-07-31",
        "2026-08-01",
        "2026-08-02",
    ]


def test_failed_date_does_not_stop_the_rest(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-31", fail="2026-07-29")

    # Главное свойство: остальные даты всё равно отработали.
    assert len(calls(result)) == 4
    assert result.returncode == 1
    assert "неудачно 1" in result.stdout
    assert "2026-07-29 ingest" in result.stderr


def test_every_failed_date_is_listed(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-08-01", fail="2026-07-29 2026-08-01")

    assert result.returncode == 1
    assert "готово 3" in result.stdout
    assert "неудачно 2" in result.stdout
    assert "2026-07-29 ingest" in result.stderr
    assert "2026-08-01 ingest" in result.stderr


def test_failure_output_shows_why(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-28", fail="2026-07-28")

    assert "источник недоступен" in result.stderr


def test_all_dates_ok_exits_zero(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-30")

    assert result.returncode == 0
    assert "неудачно 0" in result.stdout


def test_published_partitions_are_reported_as_skipped(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-30", skip="2026-07-29")

    assert result.returncode == 0
    assert "пропущено 1" in result.stdout
    assert "готово 2" in result.stdout


def test_runs_every_target_for_each_date(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-29", targets="ingest fx")

    assert [line.split()[0] for line in calls(result)] == ["ingest", "fx", "ingest", "fx"]


def test_one_failed_target_does_not_skip_the_other(stub: Path, tmp_path: Path):
    result = run(
        stub, tmp_path, start="2026-07-28", end="2026-07-28", targets="ingest fx", fail="2026-07-28"
    )

    # Обе команды за дату попробованы, обе отмечены неудачными.
    assert len(calls(result)) == 2
    assert "неудачно 2" in result.stdout


def test_flags_reach_every_command(stub: Path, tmp_path: Path):
    result = run(stub, tmp_path, start="2026-07-28", end="2026-07-29", flags="--force")

    assert all("--force" in line for line in calls(result))


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-07-31", "2026-07-28"),  # START позже END
        ("28.07.2026", "2026-07-31"),  # не ISO
        ("2026-07-28", ""),  # END не задан
    ],
)
def test_bad_range_fails_before_touching_the_source(
    stub: Path, tmp_path: Path, start: str, end: str
):
    result = run(stub, tmp_path, start=start, end=end)

    assert result.returncode == 2
    assert calls(result) == []
