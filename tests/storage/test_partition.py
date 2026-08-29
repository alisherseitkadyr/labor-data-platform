"""Коммит партиции: порядок шагов и состояние хранилища при падении на каждом.

Главное свойство, которое здесь проверяется: пока `_SUCCESS` не выставлен,
партиция невалидна, и ни один сбой не оставляет её «наполовину верной».
"""

import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest

from labor_market.errors import PartitionCommitError
from labor_market.storage.partition import PartitionBounds, PartitionLayout, PartitionPublisher
from tests.fakes import FakeObjectStore

DAY = date(2026, 8, 27)
SCHEMA = pa.schema([pa.field("id", pa.string()), pa.field("_run_id", pa.string())])
TARGET = "bronze/trudvsem_vacancies/dt=2026-08-27/"
MARKER = TARGET + "_SUCCESS"
STAGING = "_tmp/trudvsem_vacancies/dt=2026-08-27/run_id={run}/"


def publisher(store: FakeObjectStore, run_id: str = "run-1") -> PartitionPublisher:
    return PartitionPublisher(
        store,
        dataset="trudvsem_vacancies",
        day=DAY,
        run_id=run_id,
        source="trudvsem",
        layout=PartitionLayout(),
    )


def stage(pub: PartitionPublisher, tmp_path: Path, names: tuple[str, ...], payload: bytes) -> None:
    for index, name in enumerate(names):
        path = tmp_path / name
        path.write_bytes(payload + str(index).encode())
        pub.stage(name, path, rows=10)


def publish(pub: PartitionPublisher) -> None:
    pub.publish(schema=SCHEMA, bounds=PartitionBounds("date_modify", "2026-08-27", "2026-08-28"))


def prepare(
    store: FakeObjectStore, tmp_path: Path, run_id: str, payload: bytes
) -> PartitionPublisher:
    pub = publisher(store, run_id)
    stage(pub, tmp_path, ("part-0000.parquet", "part-0001.parquet"), payload)
    return pub


def test_publish_moves_parts_and_marks_partition(tmp_path: Path):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))

    assert store.keys(TARGET) == [
        MARKER,
        TARGET + "part-0000.parquet",
        TARGET + "part-0001.parquet",
    ]
    # Стейджинг убран: мусор в _tmp остаётся только после сбоя.
    assert store.keys("_tmp/") == []


def test_marker_carries_rows_size_schema_and_bounds(tmp_path: Path):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))

    marker = json.loads(store.objects[MARKER])
    assert marker["rows"] == 20
    assert marker["run_id"] == "run-1"
    assert [f["name"] for f in marker["files"]] == ["part-0000.parquet", "part-0001.parquet"]
    assert marker["partition_size_bytes"] == sum(f["size_bytes"] for f in marker["files"])
    assert marker["partition_size_bytes"] > 0
    assert marker["bounds_column"] == "date_modify"
    assert (marker["bounds_min"], marker["bounds_max"]) == ("2026-08-27", "2026-08-28")
    assert [f["name"] for f in marker["schema"]] == ["id", "_run_id"]


def test_rerun_replaces_partition_instead_of_appending(tmp_path: Path):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))

    second = publisher(store, "run-2")
    stage(second, tmp_path, ("part-0000.parquet",), b"second")
    publish(second)

    # Инвариант 1: вторая часть первого прогона не пережила публикацию второго.
    assert store.keys(TARGET) == [MARKER, TARGET + "part-0000.parquet"]
    assert store.objects[TARGET + "part-0000.parquet"] == b"second0"
    assert json.loads(store.objects[MARKER])["run_id"] == "run-2"


def test_is_published_reads_marker(tmp_path: Path):
    store = FakeObjectStore()
    pub = prepare(store, tmp_path, "run-1", b"first")
    assert not pub.is_published()
    publish(pub)
    assert publisher(store, "run-2").is_published()


def test_abort_leaves_published_partition_untouched(tmp_path: Path):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))
    before = dict(store.objects)

    failed = publisher(store, "run-2")
    stage(failed, tmp_path, ("part-0000.parquet",), b"second")
    failed.abort()

    assert store.objects == before


@pytest.mark.parametrize(
    ("operation", "step"),
    [
        ("delete", "drop_marker"),
        ("copy", "copy"),
        ("put_bytes", "put_marker"),
    ],
)
def test_failure_during_commit_leaves_partition_invalid(tmp_path: Path, operation: str, step: str):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))

    second = publisher(store, "run-2")
    stage(second, tmp_path, ("part-0000.parquet",), b"second")
    store.fail_on(operation)

    with pytest.raises(PartitionCommitError) as excinfo:
        publish(second)

    assert excinfo.value.step == step
    if step == "drop_marker":
        # Маркер снять не удалось — партиция ещё старая и целая.
        assert MARKER in store.objects
    else:
        # Маркера нет: читатель видит «не готова», а не битые данные.
        assert MARKER not in store.objects
    # Стейджинг цел, повторный прогон доводит публикацию до конца.
    assert store.keys(STAGING.format(run="run-2")) != []


def test_failure_while_clearing_target_leaves_no_marker(tmp_path: Path):
    store = FakeObjectStore()
    publish(prepare(store, tmp_path, "run-1", b"first"))

    second = publisher(store, "run-2")
    stage(second, tmp_path, ("part-0000.parquet",), b"second")
    # Первый delete снимает маркер, второй чистит целевой префикс.
    store.fail_on("delete", after=1)

    with pytest.raises(PartitionCommitError) as excinfo:
        publish(second)

    assert excinfo.value.step == "clear_target"
    assert MARKER not in store.objects
    assert store.keys(STAGING.format(run="run-2")) != []


def test_truncated_copy_is_caught_before_marker(tmp_path: Path):
    store = FakeObjectStore()
    pub = prepare(store, tmp_path, "run-1", b"first")

    original_copy = store.copy

    # Копия молча обрезалась: без сверки она стала бы валидной партицией
    # с заниженными цифрами.
    def truncating_copy(source_key: str, target_key: str) -> object:
        info = original_copy(source_key, target_key)
        store.objects[target_key] = store.objects[target_key][:1]
        return info

    store.copy = truncating_copy  # type: ignore[method-assign]

    with pytest.raises(PartitionCommitError) as excinfo:
        publish(pub)

    assert excinfo.value.step == "verify"
    assert MARKER not in store.objects


def test_cleanup_failure_after_marker_does_not_break_partition(tmp_path: Path):
    store = FakeObjectStore()
    pub = prepare(store, tmp_path, "run-1", b"first")
    # Уборка _tmp падает уже после коммита: партиция валидна, остаётся мусор.
    store.fail_on("delete", key_contains="_tmp/")

    publish(pub)

    assert MARKER in store.objects
    assert store.keys(STAGING.format(run="run-1")) != []
