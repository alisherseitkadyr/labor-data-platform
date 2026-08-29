"""Иерархия исключений платформы. Голый Exception не используется."""

from datetime import date


class LaborMarketError(Exception):
    """Базовое исключение платформы."""


class ConfigError(LaborMarketError):
    """Некорректная или отсутствующая конфигурация."""


class IngestError(LaborMarketError):
    """Базовая ошибка слоя ingest."""


class SchemaValidationError(IngestError):
    """Ответ источника не соответствует ожидаемой схеме."""

    def __init__(self, source: str, url: str, detail: str) -> None:
        super().__init__(f"{source}: ответ {url} не прошёл валидацию:\n{detail}")
        self.source = source
        self.url = url
        self.detail = detail


class TransientHTTPError(IngestError):
    """Временная ошибка источника (5xx): имеет смысл повторить."""

    def __init__(self, status_code: int, url: str) -> None:
        super().__init__(f"{url} ответил {status_code}")
        self.status_code = status_code
        self.url = url


class RateLimitedError(TransientHTTPError):
    """429 от источника. retry_after — секунды из заголовка Retry-After, если он был."""

    def __init__(self, url: str, retry_after: float | None = None) -> None:
        super().__init__(429, url)
        self.retry_after = retry_after


class SourceReportedError(TransientHTTPError):
    """HTTP 200, но в теле `status` не 200.

    trudvsem сообщает об ошибках телом ответа, а не кодом. Без этой проверки
    пайплайн примет ошибку за успешную пустую выгрузку.
    """

    def __init__(self, url: str, status: str) -> None:
        super().__init__(200, url)
        self.reported_status = status
        self.args = (f"{url} вернул HTTP 200 с status={status!r} в теле",)


class SourceUnavailableError(IngestError):
    """Источник недоступен после всех попыток."""


class WindowDepthExceededError(IngestError):
    """Разбиение окна упёрлось в лимит глубины — данные не потеряны молча."""

    def __init__(self, window: object, depth: int) -> None:
        super().__init__(f"глубина разбиения {depth} исчерпана на окне {window}")
        self.window = window
        self.depth = depth


class StorageError(LaborMarketError):
    """Базовая ошибка объектного хранилища."""


class ObjectStoreError(StorageError):
    """Операция с объектным хранилищем не удалась."""

    def __init__(self, operation: str, key: str, detail: str) -> None:
        super().__init__(f"{operation} {key}: {detail}")
        self.operation = operation
        self.key = key
        self.detail = detail


class PartitionCommitError(StorageError):
    """Публикация партиции сорвалась после того, как коммит начался.

    Целевая партиция при этом не имеет маркера `_SUCCESS`, то есть невалидна
    для читателя. Данные прогона лежат в `_tmp` до повторного запуска.
    """

    def __init__(self, prefix: str, step: str, detail: str) -> None:
        super().__init__(
            f"партиция {prefix} не опубликована на шаге {step}: {detail}. "
            "Маркер _SUCCESS не выставлен, партиция невалидна"
        )
        self.prefix = prefix
        self.step = step


class FxError(LaborMarketError):
    """Базовая ошибка загрузчика курсов."""


class RatesUnavailableError(FxError):
    """Фид не отдал курсов за дату.

    Нацбанк отвечает HTTP 200 и на дату без данных: в теле остаётся валидный
    `<rates>` с элементом `<info>` вместо `<item>`. Без явной проверки такой
    ответ выглядит как успешно выгруженный пустой день.
    """

    def __init__(self, day: date, detail: str) -> None:
        super().__init__(f"курсов за {day.isoformat()} нет: {detail}")
        self.day = day
        self.detail = detail
