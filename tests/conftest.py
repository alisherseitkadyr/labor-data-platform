"""Общие фикстуры. Сетевые вызовы в тестах запрещены — HTTP мокается через respx."""

from pathlib import Path

import pytest


@pytest.fixture
def fixtures_dir() -> Path:
    """Каталог с зафиксированными ответами источников."""
    return Path(__file__).parent / "fixtures"
