"""Фабрики ответов hh: фиксированные payload'ы для тестов, сети нет."""

from typing import Any

BASE_URL = "https://api.hh.ru"


def vacancy_item(vacancy_id: str, published_at: str = "2026-08-27T10:00:00+0500") -> dict[str, Any]:
    """Элемент выдачи /vacancies — поля как у источника."""
    return {
        "id": vacancy_id,
        "name": f"Data Engineer {vacancy_id}",
        "published_at": published_at,
        "created_at": published_at,
        "archived": False,
        "area": {"id": "160", "name": "Алматы", "url": f"{BASE_URL}/areas/160"},
        "employer": {"id": "1", "name": "Kaspi", "trusted": True},
        "salary": {"from": 500000, "to": None, "currency": "KZT", "gross": False},
        "professional_roles": [{"id": "10", "name": "Аналитик"}],
        "alternate_url": f"https://hh.kz/vacancy/{vacancy_id}",
        "url": f"{BASE_URL}/vacancies/{vacancy_id}",
    }


def vacancy_detail(vacancy_id: str) -> dict[str, Any]:
    """Карточка /vacancies/{id}: описание и key_skills есть только здесь."""
    return vacancy_item(vacancy_id) | {
        "description": "<p>Строим платформу</p>",
        "key_skills": [{"name": "Python"}, {"name": "ClickHouse"}],
    }


def search_response(items: list[dict[str, Any]], found: int, page: int = 0) -> dict[str, Any]:
    per_page = 100
    return {
        "items": items,
        "found": found,
        "pages": (found + per_page - 1) // per_page,
        "page": page,
        "per_page": per_page,
    }
