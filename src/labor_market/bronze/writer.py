"""Запись партиции bronze в Parquet поверх объектного хранилища.

Writer накапливает записи, режет их на части по числу строк и складывает
во временный префикс. Публикацией занимается `PartitionPublisher`: сюда
она приходит одним вызовом в `close()`.
"""

import tempfile
from datetime import UTC, date, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Final, Protocol, Self

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from labor_market.bronze.schema import BronzeDataset
from labor_market.common.timeutils import utc_now
from labor_market.storage.partition import PartitionBounds, PartitionPublisher, PublishResult

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

DEFAULT_ROWS_PER_FILE: Final = 50_000
COMPRESSION: Final = "zstd"


class RecordWriter(Protocol):
    """Куда runner складывает записи. Runner не знает ни про формат, ни про место."""

    def write(self, record: dict[str, Any]) -> None: ...

    def close(self) -> None: ...

    def discard(self) -> None: ...


class ParquetPartitionWriter:
    """Parquet-части в `_tmp`, затем атомарная публикация в `bronze`.

    Инвариант 1 (идемпотентность): партиция заменяется целиком, а не дополняется,
    поэтому повторный прогон за дату даёт то же число логических строк.
    """

    def __init__(
        self,
        dataset: BronzeDataset,
        publisher: PartitionPublisher,
        *,
        rows_per_file: int = DEFAULT_ROWS_PER_FILE,
    ) -> None:
        self.dataset = dataset
        self.written = 0
        self.result: PublishResult | None = None
        self._publisher = publisher
        self._rows_per_file = max(rows_per_file, 1)
        self._buffer: list[dict[str, Any]] = []
        self._parts = 0
        self._workdir: tempfile.TemporaryDirectory[str] | None = None
        self._min_bound: date | datetime | None = None
        self._max_bound: date | datetime | None = None
        self._started_at = utc_now()
        self._closed = False

    def write(self, record: dict[str, Any]) -> None:
        row = self.dataset.project(record)
        self._track_bounds(row)
        self._buffer.append(row)
        self.written += 1
        if len(self._buffer) >= self._rows_per_file:
            self._flush()

    def close(self) -> None:
        """Дописать остаток и опубликовать партицию одной транзакцией."""
        if self._closed:
            return
        # Пустая партиция всё равно получает одну часть: glob `*.parquet`
        # в ClickHouse на пустом префиксе падает, а файл с нулём строк несёт
        # схему и читается наравне с соседними днями.
        self._flush(allow_empty=self._parts == 0)
        try:
            self.result = self._publisher.publish(
                schema=self.dataset.schema, bounds=self._bounds(), started_at=self._started_at
            )
        finally:
            self._cleanup()

    def discard(self) -> None:
        """Выбросить недописанное, не трогая опубликованную партицию.

        Прогон, упавший до коммита, не должен подменять данные прошлого: лучше
        остаться со вчерашней целой партицией, чем с сегодняшней рваной.
        """
        if self._closed:
            return
        self._buffer.clear()
        self._publisher.abort()
        self._cleanup()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc is None:
            self.close()
        else:
            self.discard()

    def _flush(self, *, allow_empty: bool = False) -> None:
        if not self._buffer and not allow_empty:
            return
        name = f"part-{self._parts:04d}.parquet"
        path = Path(self._ensure_workdir()) / name
        table = pa.Table.from_pylist(self._buffer, schema=self.dataset.schema)
        pq.write_table(table, path, compression=COMPRESSION, version="2.6")
        self._publisher.stage(name, path, rows=table.num_rows)
        path.unlink()
        self._parts += 1
        self._buffer = []

    def _track_bounds(self, row: dict[str, Any]) -> None:
        column = self.dataset.bounds_column
        if column is None:
            return
        value = row.get(column)
        if not isinstance(value, date | datetime):
            return
        if isinstance(value, datetime) and value.tzinfo is not None:
            # В маркере границы всегда в UTC: их сравнивают между партициями,
            # а смещение источника делает такое сравнение неверным.
            value = value.astimezone(UTC)
        if self._min_bound is None or value < self._min_bound:
            self._min_bound = value
        if self._max_bound is None or value > self._max_bound:
            self._max_bound = value

    def _bounds(self) -> PartitionBounds:
        return PartitionBounds(
            column=self.dataset.bounds_column,
            min_value=self._min_bound.isoformat() if self._min_bound is not None else None,
            max_value=self._max_bound.isoformat() if self._max_bound is not None else None,
        )

    def _ensure_workdir(self) -> str:
        if self._workdir is None:
            self._workdir = tempfile.TemporaryDirectory(prefix="kz-labor-bronze-")
        return self._workdir.name

    def _cleanup(self) -> None:
        self._closed = True
        if self._workdir is not None:
            self._workdir.cleanup()
            self._workdir = None
