"""Запись записей в локальный каталог. В следующей фазе на это место встанет Parquet/MinIO."""

import json
from pathlib import Path
from types import TracebackType
from typing import Any, Protocol, Self


class RecordWriter(Protocol):
    """Куда runner складывает записи. Runner не знает про формат и место."""

    def write(self, record: dict[str, Any]) -> None: ...

    def close(self) -> None: ...

    def discard(self) -> None: ...


class JsonLinesWriter:
    """JSON Lines в `<root>/<dataset>/dt=YYYY-MM-DD/part-<run_id>.jsonl`.

    Инвариант 1 (идемпотентность): пишем во временный файл, а на close заменяем
    им всё содержимое партиции. Повторный прогон за ту же дату даёт то же число
    логических строк, а не удвоенное.
    """

    def __init__(self, root: Path, dataset: str, partition: str, run_id: str) -> None:
        self.directory = root / dataset / f"dt={partition}"
        self.target = self.directory / f"part-{run_id}.jsonl"
        self._temp = self.directory / f".part-{run_id}.jsonl.tmp"
        self._handle: Any = None
        self.written = 0

    def write(self, record: dict[str, Any]) -> None:
        if self._handle is None:
            self.directory.mkdir(parents=True, exist_ok=True)
            self._handle = self._temp.open("w", encoding="utf-8")
        self._handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        self.written += 1

    def close(self) -> None:
        if self._handle is None:
            return
        self._handle.close()
        self._handle = None
        for stale in self.directory.glob("part-*.jsonl"):
            stale.unlink()
        self._temp.replace(self.target)

    def discard(self) -> None:
        """Выбросить недописанное, не трогая опубликованную партицию.

        Прогон, упавший на середине, не должен подменять данные прошлого:
        лучше остаться со вчерашней полной партицией, чем с сегодняшней рваной.
        """
        if self._handle is not None:
            self._handle.close()
            self._handle = None
        self._temp.unlink(missing_ok=True)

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
