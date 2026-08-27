"""Фикстуры ingest."""

from typing import Any

import pytest


@pytest.fixture
def roles_payload() -> dict[str, Any]:
    return {
        "categories": [
            {
                "id": "11",
                "name": "Информационные технологии",
                "roles": [{"id": "10", "name": "Аналитик"}, {"id": "165", "name": "Дата-инженер"}],
            }
        ]
    }


@pytest.fixture
def areas_payload() -> dict[str, Any]:
    return {
        "id": "40",
        "name": "Казахстан",
        "parent_id": None,
        "areas": [
            {"id": "159", "name": "Астана", "parent_id": "40", "areas": []},
            {"id": "160", "name": "Алматы", "parent_id": "40", "areas": []},
        ],
    }
