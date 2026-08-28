"""Фабрики ответов trudvsem: фиксированные payload'ы для тестов, сети нет."""

from typing import Any

BASE_URL = "https://opendata.trudvsem.ru/api/v1/vacancies"


def vacancy(vacancy_id: str, region_code: str = "7700000000000") -> dict[str, Any]:
    """Вакансия как её отдаёт источник — с дефисами в ключах."""
    return {
        "id": vacancy_id,
        "source": "Вакансия работодателя",
        "creation-date": "2026-08-26",
        "date_modify": "2026-08-27T10:00:00+03:00",
        "region": {"region_code": region_code, "name": "Город Москва"},
        "company": {
            "companycode": "1027739081556",
            "name": "НИИ Стали",
            "inn": "7713070243",
            "ogrn": "1027739081556",
            "url": "https://niistali.ru",
            "email": "mail@niistali.ru",
            "hr-agency": False,
        },
        "salary": "от 90000",
        "salary_min": 90000,
        "salary_max": None,
        "job-name": f"Инженер-технолог {vacancy_id}",
        "schedule": "Полный рабочий день",
        "qualification": "Высшее образование",
        "requirements": "Опыт работы от года",
        "duty": "Разработка технологических процессов",
        "category": {"specialisation": "Производство"},
        "requirement": {"education": "Высшее", "experience": 1},
        "addresses": {
            "address": [{"location": "Москва, ул. Дубнинская", "lng": 37.5, "lat": 55.8}]
        },
        "vac_url": f"https://trudvsem.ru/vacancy/card/{vacancy_id}",
        "social_protected": "",
        "contact_list": [{"contact_type": "Телефон", "contact_value": "+7 495 000-00-00"}],
    }


def response(vacancies: list[dict[str, Any]], total: int, limit: int = 100) -> dict[str, Any]:
    """Успешный ответ: status приходит строкой."""
    return {
        "status": "200",
        "request": {"api": "v1"},
        "meta": {"total": total, "limit": limit},
        "results": {"vacancies": [{"vacancy": item} for item in vacancies]},
    }


def error_response(status: str = "500") -> dict[str, Any]:
    """Ошибка источника: HTTP 200, а беда — в теле."""
    return {"status": status, "request": {"api": "v1"}, "meta": {"total": 0}}
