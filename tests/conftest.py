"""Общие фикстуры. Сетевые вызовы в тестах запрещены — HTTP мокается через respx."""

from pathlib import Path

import pytest

from labor_market.ingest.regions import RegionRef

MOSCOW = RegionRef("7700000000000", "Город Москва")
SPB = RegionRef("7800000000000", "Город Санкт-Петербург")
OMSK = RegionRef("5500000000000", "Омская область")


@pytest.fixture
def regions() -> tuple[RegionRef, ...]:
    return (MOSCOW, SPB, OMSK)


@pytest.fixture
def regions_csv(tmp_path: Path, regions: tuple[RegionRef, ...]) -> Path:
    path = tmp_path / "regions.csv"
    lines = ["region_code,name", *(f"{r.region_code},{r.name}" for r in regions)]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path
