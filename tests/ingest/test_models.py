"""Модель — контракт с источником: молча портиться данные не должны."""

import pytest
from pydantic import ValidationError

from labor_market.ingest.models import Vacancy, VacancyResponse
from tests.ingest.factories import response, vacancy


def test_parses_response_envelope():
    parsed = VacancyResponse.model_validate(response([vacancy("a")], total=1))
    assert parsed.status == "200"
    assert parsed.meta.total == 1
    assert parsed.results.vacancies[0].vacancy.region.region_code == "7700000000000"


def test_hyphenated_keys_are_aliased_not_renamed():
    parsed = Vacancy.model_validate(vacancy("a"))
    assert parsed.job_name == "Инженер-технолог a"
    assert parsed.creation_date.isoformat() == "2026-08-26"
    assert parsed.company is not None
    assert parsed.company.hr_agency is False
    # В дампе ключи остаются как у источника.
    assert "job-name" in parsed.model_dump(by_alias=True)
    assert "hr-agency" in parsed.model_dump(by_alias=True)["company"]


def test_keeps_both_salary_forms():
    parsed = Vacancy.model_validate(vacancy("a"))
    # Строка и разобранные числа сохраняются рядом: в фазе 3 они сверяются.
    assert parsed.salary == "от 90000"
    assert parsed.salary_min == 90000
    assert parsed.salary_max is None


def test_experience_accepts_both_shapes():
    # Источник отдаёт и число, и строку вроде "от 0" — ломаться нельзя ни на чём.
    assert Vacancy.model_validate(vacancy("a") | {"requirement": {"experience": 2}})
    loose = Vacancy.model_validate(vacancy("a") | {"requirement": {"experience": "от 0"}})
    assert loose.requirement is not None
    assert loose.requirement.experience == "от 0"


def test_unknown_field_survives_instead_of_breaking():
    parsed = Vacancy.model_validate(vacancy("a") | {"brand_new_field": {"nested": 1}})
    assert parsed.model_dump()["brand_new_field"] == {"nested": 1}


def test_missing_required_field_names_the_field():
    payload = vacancy("a")
    del payload["region"]
    with pytest.raises(ValidationError, match="region"):
        Vacancy.model_validate(payload)


def test_missing_total_is_a_contract_break():
    payload = response([], total=0)
    del payload["meta"]["total"]
    with pytest.raises(ValidationError, match="total"):
        VacancyResponse.model_validate(payload)


def test_missing_vacancies_key_is_a_contract_break():
    """Переименование ключа обязано ломать валидацию, а не давать пустой успех."""
    payload = response([vacancy("a")], total=1)
    del payload["results"]["vacancies"]
    with pytest.raises(ValidationError, match="vacancies"):
        VacancyResponse.model_validate(payload)


def test_empty_day_without_vacancies_key_is_valid():
    """Пустой день источник отдаёт как results: {} — падать тут не на чем."""
    parsed = VacancyResponse.model_validate(
        {"status": "200", "request": {"api": "v1"}, "meta": {"total": 0}, "results": {}}
    )
    assert parsed.meta.total == 0
    assert parsed.results.vacancies == []


def test_empty_list_with_positive_total_is_allowed():
    """Пустая страница при непустом total — забота runner'а, а не валидации."""
    parsed = VacancyResponse.model_validate(response([], total=500))
    assert parsed.results.vacancies == []


def test_renamed_collection_is_a_contract_break():
    payload = response([vacancy("a")], total=1)
    payload["results"]["items"] = payload["results"].pop("vacancies")
    with pytest.raises(ValidationError, match="vacancies"):
        VacancyResponse.model_validate(payload)


def test_missing_results_is_a_contract_break():
    payload = response([], total=0)
    del payload["results"]
    with pytest.raises(ValidationError, match="results"):
        VacancyResponse.model_validate(payload)
