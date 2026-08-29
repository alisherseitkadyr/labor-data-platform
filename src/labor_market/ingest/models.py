"""Контракт с trudvsem open data API.

`extra="allow"` — новое поле источника не роняет прогон и целиком доезжает
до bronze. Исчезновение или смена типа обязательного поля обязаны давать
ValidationError с именем поля, а не тихо испорченные данные.

Ключи с дефисами (`creation-date`, `job-name`, `hr-agency`) заведены алиасами:
имя поля в Python валидное, а в `_raw` и в дампе остаётся как у источника.
"""

from datetime import date, datetime

from pydantic import BaseModel, ConfigDict, Field


class TrudvsemModel(BaseModel):
    """База для всех моделей источника."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class Region(TrudvsemModel):
    region_code: str
    name: str | None = None


class Company(TrudvsemModel):
    companycode: str | None = None
    name: str | None = None
    inn: str | None = None
    ogrn: str | None = None
    url: str | None = None
    email: str | None = None
    hr_agency: bool | None = Field(default=None, alias="hr-agency")


class Category(TrudvsemModel):
    specialisation: str | None = None


class Requirement(TrudvsemModel):
    education: str | None = None
    # Источник отдаёт и число (0, 1, 2), и строку вроде "от 0" — оба варианта
    # встречаются в одной выгрузке. Приводить к одному типу здесь нельзя:
    # bronze обязан остаться близким к источнику, нормализация — дело silver.
    experience: int | str | None = None


class Address(TrudvsemModel):
    location: str | None = None
    lng: float | None = None
    lat: float | None = None


class Addresses(TrudvsemModel):
    address: list[Address] = Field(default_factory=list)


class Vacancy(TrudvsemModel):
    """Вакансия. Приходит целиком в выдаче — отдельной карточки у источника нет."""

    id: str
    source: str | None = None
    creation_date: date | None = Field(default=None, alias="creation-date")
    date_modify: datetime | None = None
    region: Region
    company: Company | None = None

    # Зарплата приходит и строкой ("от 90000"), и разобранными числами.
    # Храним оба: в фазе 3 собственный парсер строки сверяется с полями источника,
    # расхождения идут в anomaly report.
    salary: str | None = None
    salary_min: int | None = None
    salary_max: int | None = None

    job_name: str | None = Field(default=None, alias="job-name")
    schedule: str | None = None
    qualification: str | None = None
    requirements: str | None = None
    duty: str | None = None
    category: Category | None = None
    requirement: Requirement | None = None
    addresses: Addresses | None = None
    vac_url: str | None = None
    social_protected: str | None = None
    contact_list: list[dict[str, object]] = Field(default_factory=list)


class VacancyEntry(TrudvsemModel):
    """Элемент `results.vacancies[]` — обёртка вокруг одной вакансии."""

    vacancy: Vacancy


class Results(TrudvsemModel):
    # Без default: пропавший или переименованный ключ обязан ломать валидацию,
    # а не превращаться в пустую успешную выгрузку.
    vacancies: list[VacancyEntry]


class Meta(TrudvsemModel):
    total: int
    limit: int | None = None


class ApiRequest(TrudvsemModel):
    api: str | None = None


class VacancyResponse(TrudvsemModel):
    """Ответ GET /vacancies. `status` — строка, и она же несёт ошибки."""

    status: str
    request: ApiRequest | None = None
    meta: Meta
    results: Results
