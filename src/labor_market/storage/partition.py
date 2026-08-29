"""Атомарная публикация партиции в объектном хранилище.

В S3 нет ни каталогов, ни атомарного переименования, поэтому «партиция готова»
не может быть свойством префикса. Точкой коммита служит отдельный объект
`_SUCCESS`: его выставление — единственный атомарный PUT, до которого партиция
для читателя невалидна, а после — валидна.

Порядок шагов и поведение при падении на каждом из них описаны в README,
раздел Failure modes. Здесь важно одно: маркер снимается ПЕРВЫМ, раньше, чем
партиция становится неполной.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any, Final

import pyarrow as pa
import structlog

from labor_market.common.timeutils import utc_now
from labor_market.errors import ObjectStoreError, PartitionCommitError
from labor_market.storage.objectstore import ObjectStore

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

SUCCESS_MARKER: Final = "_SUCCESS"
MARKER_VERSION: Final = 1


@dataclass(frozen=True, slots=True)
class PartitionLayout:
    """Раскладка префиксов в бакете.

    `_tmp` лежит рядом с `bronze`, а не внутри: иначе glob вида
    `bronze/**/*.parquet` в ClickHouse подхватит недописанные части прогона.
    """

    bronze_root: str = "bronze"
    tmp_root: str = "_tmp"

    def target_prefix(self, dataset: str, day: date) -> str:
        return f"{self.bronze_root}/{dataset}/dt={day.isoformat()}/"

    def staging_prefix(self, dataset: str, day: date, run_id: str) -> str:
        return f"{self.tmp_root}/{dataset}/dt={day.isoformat()}/run_id={run_id}/"

    def marker_key(self, dataset: str, day: date) -> str:
        return self.target_prefix(dataset, day) + SUCCESS_MARKER


@dataclass(frozen=True, slots=True)
class StagedPart:
    """Часть партиции, уже лежащая во временном префиксе."""

    name: str
    staging_key: str
    rows: int
    size_bytes: int
    etag: str


@dataclass(frozen=True, slots=True)
class PartitionBounds:
    """Границы партиции по колонке времени — для проверок фазы 6.

    Строки, а не datetime: маркер читается и SQL'ем, и глазами, а лишний
    парсинг типов на этой границе не нужен.
    """

    column: str | None = None
    min_value: str | None = None
    max_value: str | None = None


@dataclass(slots=True)
class PublishResult:
    """Что получилось опубликовать. Возвращается наружу и печатается в лог."""

    prefix: str
    rows: int
    files: int
    partition_size_bytes: int
    marker: dict[str, Any] = field(default_factory=dict)


class PartitionPublisher:
    """Стейджит части прогона и публикует их одной транзакцией.

    Publisher не знает про Parquet: ему дают готовые файлы и схему.
    """

    def __init__(
        self,
        store: ObjectStore,
        *,
        dataset: str,
        day: date,
        run_id: str,
        source: str,
        layout: PartitionLayout | None = None,
    ) -> None:
        self._store = store
        self._layout = layout or PartitionLayout()
        self._dataset = dataset
        self._day = day
        self._run_id = run_id
        self._source = source
        self._staged: list[StagedPart] = []

    @property
    def target_prefix(self) -> str:
        return self._layout.target_prefix(self._dataset, self._day)

    @property
    def staging_prefix(self) -> str:
        return self._layout.staging_prefix(self._dataset, self._day, self._run_id)

    @property
    def marker_key(self) -> str:
        return self._layout.marker_key(self._dataset, self._day)

    def is_published(self) -> bool:
        """Есть ли у партиции валидный маркер. Основа для --skip-if-exists."""
        return self._store.head(self.marker_key) is not None

    def read_marker(self) -> dict[str, Any] | None:
        """Содержимое `_SUCCESS`, если партиция опубликована."""
        if not self.is_published():
            return None
        payload: dict[str, Any] = json.loads(self._store.get_bytes(self.marker_key))
        return payload

    def stage(self, name: str, path: Path, *, rows: int) -> StagedPart:
        """Залить одну часть во временный префикс. Целевая партиция не тронута."""
        key = self.staging_prefix + name
        info = self._store.put_file(key, path)
        part = StagedPart(name, key, rows, info.size_bytes, info.etag)
        self._staged.append(part)
        log.debug("partition.staged", key=key, rows=rows, size_bytes=info.size_bytes)
        return part

    def abort(self) -> None:
        """Выбросить стейджинг. Целевая партиция остаётся такой, какой была."""
        try:
            self._delete_prefix(self.staging_prefix)
        except ObjectStoreError as exc:
            # Мусор в _tmp безвреден: bronze-глобы его не видят, а прибрать
            # можно lifecycle-правилом. Ронять из-за него прогон незачем.
            log.warning(
                "partition.abort.cleanup_failed", prefix=self.staging_prefix, error=str(exc)
            )
        self._staged.clear()

    def publish(
        self, *, schema: pa.Schema, bounds: PartitionBounds, started_at: datetime | None = None
    ) -> PublishResult:
        """Коммит: снять маркер, стереть старое, скопировать новое, выставить маркер.

        Окно между шагом «снять маркер» и шагом «выставить маркер» — интервал,
        в котором старых данных уже нет, а новые ещё не объявлены готовыми.
        Партиция в нём невалидна для читателя, а не наполовину верна.
        """
        log.info(
            "partition.commit.begin",
            prefix=self.target_prefix,
            run_id=self._run_id,
            files=len(self._staged),
            rows=sum(part.rows for part in self._staged),
        )
        self._step("drop_marker", self._drop_marker)
        self._step("clear_target", lambda: self._delete_prefix(self.target_prefix))
        self._step("copy", self._copy_staged)
        self._step("verify", self._verify)
        marker = self._marker_payload(schema, bounds, started_at)
        self._step("put_marker", lambda: self._store.put_bytes(self.marker_key, _dump(marker)))

        result = PublishResult(
            prefix=self.target_prefix,
            rows=marker["rows"],
            files=len(self._staged),
            partition_size_bytes=marker["partition_size_bytes"],
            marker=marker,
        )
        # Партиция уже валидна: всё, что дальше, — уборка, и её падение
        # оставляет мусор, а не битые данные.
        self.abort()

        log.info(
            "partition.commit.done",
            prefix=self.target_prefix,
            rows=result.rows,
            files=result.files,
            partition_size_bytes=result.partition_size_bytes,
        )
        return result

    def _step[T](self, name: str, action: Callable[[], T]) -> T:
        try:
            return action()
        except ObjectStoreError as exc:
            # Шаг коммита в логе нужен именно здесь: по нему видно, успел ли
            # прогон дойти до маркера, то есть валидна партиция или нет.
            log.exception("partition.commit.failed", prefix=self.target_prefix, step=name)
            raise PartitionCommitError(self.target_prefix, name, exc.detail) from exc

    def _drop_marker(self) -> None:
        """Снимается первым: партиция становится невалидной раньше, чем неполной."""
        self._store.delete([self.marker_key])

    def _delete_prefix(self, prefix: str) -> None:
        keys = [info.key for info in self._store.list_objects(prefix)]
        if keys:
            self._store.delete(keys)

    def _copy_staged(self) -> None:
        for part in self._staged:
            self._store.copy(part.staging_key, self.target_prefix + part.name)

    def _verify(self) -> None:
        """Сверить копии с оригиналами до того, как они станут «успехом».

        Обрезанная копия, объявленная валидной партицией, — худший из исходов:
        она не падает, она молча занижает цифры в витринах. Размер читается
        отдельным HEAD, а не берётся из ответа copy: проверка должна быть
        независимой от той операции, которую проверяет.
        """
        for part in self._staged:
            key = self.target_prefix + part.name
            info = self._store.head(key)
            if info is None:
                raise ObjectStoreError("verify", key, "копия не найдена после copy")
            if info.size_bytes != part.size_bytes:
                raise ObjectStoreError(
                    "verify",
                    key,
                    f"размер копии {info.size_bytes} не совпал с оригиналом {part.size_bytes}",
                )
            if part.etag and info.etag and info.etag != part.etag:
                raise ObjectStoreError(
                    "verify", key, f"ETag копии {info.etag} не совпал с {part.etag}"
                )

    def _marker_payload(
        self, schema: pa.Schema, bounds: PartitionBounds, started_at: datetime | None
    ) -> dict[str, Any]:
        return {
            "marker_version": MARKER_VERSION,
            "dataset": self._dataset,
            "source": self._source,
            "partition": self._day.isoformat(),
            "prefix": self.target_prefix,
            "run_id": self._run_id,
            "rows": sum(part.rows for part in self._staged),
            "files": [
                {"name": part.name, "rows": part.rows, "size_bytes": part.size_bytes}
                for part in self._staged
            ],
            "partition_size_bytes": sum(part.size_bytes for part in self._staged),
            "bounds_column": bounds.column,
            "bounds_min": bounds.min_value,
            "bounds_max": bounds.max_value,
            "schema": [
                {"name": field_.name, "type": str(field_.type), "nullable": field_.nullable}
                for field_ in schema
            ],
            "started_at": started_at.isoformat() if started_at is not None else None,
            "written_at": utc_now().isoformat(),
        }


def _dump(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
