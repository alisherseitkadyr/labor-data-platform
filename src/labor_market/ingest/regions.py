"""Справочник регионов из seed-файла.

У trudvsem нет эндпоинта справочника (`/regions`, `/dictionary/regions` — 404),
поэтому список кодов лежит в репозитории и читается с диска. Сгенерирован
одноразовым проходом по ленте (`labor-market bootstrap-regions`); расхождение
суммы `total` по регионам с глобальным `total` означает, что появился регион
вне файла и его пора обновить.
"""

import csv
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path

from labor_market.errors import ConfigError

REGION_CODE_LENGTH = 13
FIELDNAMES = ("region_code", "name")


@dataclass(frozen=True, slots=True)
class RegionRef:
    """Строка справочника: код региона и его имя."""

    region_code: str
    name: str


def load_regions(path: Path) -> tuple[RegionRef, ...]:
    """Прочитать seed-файл. Пустой или битый файл — явная ошибка конфигурации."""
    if not path.exists():
        raise ConfigError(
            f"справочник регионов не найден: {path}. "
            "Сгенерируй его командой `labor-market bootstrap-regions`"
        )
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))

    regions: list[RegionRef] = []
    for index, row in enumerate(rows, start=2):
        code = (row.get("region_code") or "").strip()
        if len(code) != REGION_CODE_LENGTH or not code.isdigit():
            raise ConfigError(
                f"{path}:{index}: region_code должен быть 13 цифрами, получено {code!r}"
            )
        regions.append(RegionRef(code, (row.get("name") or "").strip()))

    if not regions:
        raise ConfigError(f"{path}: справочник пуст")
    return tuple(regions)


def write_regions(path: Path, regions: Iterable[RegionRef]) -> None:
    """Записать справочник, отсортировав по коду — diff остаётся читаемым."""
    path.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted({region.region_code: region for region in regions}.values(), key=code_of)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDNAMES)
        writer.writeheader()
        for region in ordered:
            writer.writerow({"region_code": region.region_code, "name": region.name})


def code_of(region: RegionRef) -> str:
    return region.region_code


def codes(regions: Sequence[RegionRef]) -> tuple[str, ...]:
    return tuple(region.region_code for region in regions)
