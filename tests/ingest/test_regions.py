"""Seed-справочник регионов: читается с диска, битый файл — явная ошибка."""

from pathlib import Path

import pytest

from labor_market.errors import ConfigError
from labor_market.ingest.regions import RegionRef, codes, load_regions, write_regions


def test_loads_seed_file(regions_csv: Path):
    loaded = load_regions(regions_csv)
    assert codes(loaded)[0] == "7700000000000"
    assert loaded[0].name == "Город Москва"


def test_missing_file_names_the_fix(tmp_path: Path):
    with pytest.raises(ConfigError, match="bootstrap-regions"):
        load_regions(tmp_path / "нет.csv")


def test_empty_file_is_rejected(tmp_path: Path):
    path = tmp_path / "regions.csv"
    path.write_text("region_code,name\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="пуст"):
        load_regions(path)


def test_malformed_code_is_rejected_with_line_number(tmp_path: Path):
    path = tmp_path / "regions.csv"
    path.write_text("region_code,name\n77,Москва\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="13 цифрами"):
        load_regions(path)


def test_write_sorts_and_deduplicates(tmp_path: Path):
    path = tmp_path / "regions.csv"
    write_regions(
        path,
        [
            RegionRef("7800000000000", "СПб"),
            RegionRef("0100000000000", "Адыгея"),
            RegionRef("7800000000000", "СПб"),
        ],
    )
    assert codes(load_regions(path)) == ("0100000000000", "7800000000000")


def test_committed_seed_is_valid():
    """Файл в репозитории должен читаться теми же правилами, что и любой другой."""
    seed = Path(__file__).parents[2] / "data" / "regions.csv"
    loaded = load_regions(seed)
    assert len(loaded) > 80
    assert all(len(region.region_code) == 13 for region in loaded)
