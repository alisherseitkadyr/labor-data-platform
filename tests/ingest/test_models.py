"""Модель — контракт с источником: молча портиться данные не должны."""

import pytest
from pydantic import ValidationError

from kz_labor.ingest.models import VacancySearchResponse, VacancyShort
from tests.ingest.factories import search_response, vacancy_item


def test_parses_search_response():
    parsed = VacancySearchResponse.model_validate(search_response([vacancy_item("1")], found=1))
    assert parsed.found == 1
    assert parsed.items[0].id == "1"
    assert parsed.items[0].area.name == "Алматы"


def test_salary_from_is_aliased():
    vacancy = VacancyShort.model_validate(vacancy_item("1"))
    assert vacancy.salary is not None
    assert vacancy.salary.from_ == 500000


def test_unknown_field_survives_instead_of_breaking():
    payload = vacancy_item("1") | {"brand_new_field": {"nested": 1}}
    vacancy = VacancyShort.model_validate(payload)
    assert vacancy.model_dump()["brand_new_field"] == {"nested": 1}


def test_missing_required_field_names_the_field():
    payload = vacancy_item("1")
    del payload["published_at"]
    with pytest.raises(ValidationError, match="published_at"):
        VacancyShort.model_validate(payload)


def test_wrong_type_names_the_field():
    payload = vacancy_item("1") | {"area": "Алматы"}
    with pytest.raises(ValidationError, match="area"):
        VacancyShort.model_validate(payload)


def test_anonymous_employer_is_not_an_error():
    payload = vacancy_item("1") | {"employer": {"name": "Скрытый"}}
    assert VacancyShort.model_validate(payload).employer is not None
