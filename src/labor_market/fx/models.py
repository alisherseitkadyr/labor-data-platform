"""Контракт с XML-фидом Нацбанка РК.

Формат — RSS-подобный `<rates>` со списком `<item>`. Смена имени поля должна
давать ValidationError, а не тихо пустые курсы, поэтому разобранные элементы
проходят через pydantic, а не читаются из дерева напрямую.

Одна ловушка разметки: теги `title` и `description` есть и у документа,
и у каждого `<item>`. Искать их через `.//title` нельзя — только внутри item.
"""

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Нацбанк отдаёт дату в человеческом формате, а не ISO.
FEED_DATE_FORMAT = "%d.%m.%Y"


class NbkModel(BaseModel):
    """База для моделей фида."""

    model_config = ConfigDict(extra="forbid")


class RateItem(NbkModel):
    """Один курс.

    `quant` — сколько единиц валюты стоят `description` тенге: у драма это 10,
    у донга 10 000. Без деления курс завышается в `quant` раз.
    """

    currency: str = Field(min_length=1)
    fullname: str | None = None
    rate: Decimal
    quant: int = Field(gt=0)
    # Пустые у дат, где курс не пересчитывался.
    index: str | None = None
    change: Decimal | None = None

    @field_validator("rate")
    @classmethod
    def _rate_must_be_positive(cls, value: Decimal) -> Decimal:
        if value <= 0:
            raise ValueError(f"курс должен быть положительным, получено {value}")
        return value


class RatesDocument(NbkModel):
    """Разобранный ответ фида за одну дату."""

    rate_date: date
    items: list[RateItem]

    @property
    def is_carried_forward(self) -> bool:
        """Курс за дату не пересчитывался, фид отдал последний доступный.

        Признак дневной, а не валютный: отдельная валюта может честно не
        двинуться за сутки, но все сразу — нет. Проверено на живом фиде:
        в будни нулевое изменение у 0-8 валют из 48, в выходной — у всех 48.

        Это вывод ingest, а не факт источника: в bronze едут и сырые
        `rate_change`/`rate_index`, чтобы silver мог пересчитать по-своему.
        """
        return bool(self.items) and all(
            item.change is not None and item.change == 0 for item in self.items
        )


def parse_feed_date(raw: str) -> date:
    """`27.08.2026` — формат фида. ISO он не понимает и не отдаёт."""
    return datetime.strptime(raw.strip(), FEED_DATE_FORMAT).date()  # noqa: DTZ007


def build_document(feed_date: str, items: list[dict[str, str | None]]) -> RatesDocument:
    """Свести сырые строки XML к типизированному документу.

    Переименование тега фида даёт здесь ValidationError по обязательному полю:
    `_normalise` вернёт None, и модель не соберётся. Появление нового тега,
    наоборот, прогон не роняет — оно доезжает до bronze в `_raw`.
    """
    return RatesDocument(
        rate_date=parse_feed_date(feed_date),
        items=[RateItem.model_validate(_normalise(item)) for item in items],
    )


def _normalise(item: dict[str, str | None]) -> dict[str, object]:
    """Имена полей фида — в имена модели, пустые строки — в None."""
    cleaned = {key: (value.strip() if value else None) for key, value in item.items()}
    return {
        "currency": cleaned.get("title"),
        "fullname": cleaned.get("fullname"),
        "rate": cleaned.get("description"),
        "quant": cleaned.get("quant"),
        "index": cleaned.get("index"),
        "change": cleaned.get("change"),
    }
