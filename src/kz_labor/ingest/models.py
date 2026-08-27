"""Контракт с hh API.

`extra="allow"` — новое поле источника не роняет прогон и целиком доезжает
до bronze (в `_raw` и в дампе модели). А вот изменение типа или исчезновение
обязательного поля обязано давать ValidationError с именем поля, а не тихо
испорченные данные.
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class HHModel(BaseModel):
    """База для всех моделей источника."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class NamedRef(HHModel):
    """Справочная пара id/name: type, experience, employment, schedule."""

    id: str | None = None
    name: str | None = None


class Area(HHModel):
    id: str
    name: str
    url: str | None = None


class Employer(HHModel):
    # id отсутствует у анонимных работодателей — это не ошибка схемы.
    id: str | None = None
    name: str | None = None
    alternate_url: str | None = None
    trusted: bool | None = None


class Salary(HHModel):
    # `from` — ключевое слово Python, поэтому поле переименовано, а алиас сохранён.
    from_: int | None = Field(default=None, alias="from")
    to: int | None = None
    currency: str | None = None
    gross: bool | None = None


class KeySkill(HHModel):
    name: str


class ProfessionalRole(HHModel):
    id: str
    name: str | None = None


class Snippet(HHModel):
    requirement: str | None = None
    responsibility: str | None = None


class VacancyShort(HHModel):
    """Вакансия в выдаче поиска."""

    id: str
    name: str
    published_at: datetime
    created_at: datetime | None = None
    archived: bool | None = None
    area: Area
    employer: Employer | None = None
    salary: Salary | None = None
    type: NamedRef | None = None
    experience: NamedRef | None = None
    employment: NamedRef | None = None
    schedule: NamedRef | None = None
    professional_roles: list[ProfessionalRole] = Field(default_factory=list)
    snippet: Snippet | None = None
    alternate_url: str | None = None
    url: str | None = None


class VacancyFull(VacancyShort):
    """Карточка вакансии: описание и навыки есть только в /vacancies/{id}."""

    description: str | None = None
    key_skills: list[KeySkill] = Field(default_factory=list)


class VacancySearchResponse(HHModel):
    """Ответ GET /vacancies."""

    items: list[VacancyShort]
    found: int
    pages: int
    page: int
    per_page: int
