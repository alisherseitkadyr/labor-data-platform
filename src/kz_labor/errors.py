"""Иерархия исключений платформы. Голый Exception не используется."""


class KzLaborError(Exception):
    """Базовое исключение платформы."""


class ConfigError(KzLaborError):
    """Некорректная или отсутствующая конфигурация."""


class IngestError(KzLaborError):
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


class SourceUnavailableError(IngestError):
    """Источник недоступен после всех попыток."""


class WindowDepthExceededError(IngestError):
    """Разбиение окна упёрлось в лимит глубины — данные не потеряны молча."""

    def __init__(self, window: object, depth: int) -> None:
        super().__init__(f"глубина разбиения {depth} исчерпана на окне {window}")
        self.window = window
        self.depth = depth
