"""HTTP-клиент фида Нацбанка РК: запрос, ретраи, разбор XML.

Клиент синхронный намеренно: за дату делается ровно один запрос, и async тут
не даёт ничего, кроме лишнего слоя (правило про async в CLAUDE.md).

Три поведения источника, проверенные живыми запросами:

- Дата без данных приходит **HTTP 200** с валидным `<rates>`, где вместо
  `<item>` стоит `<info>на выбранную дату информации нет.</info>`.
- Битый `fdate` приходит **HTTP 200** с телом JSON, а не XML.
- Выходных «без курса» не бывает: фид сам подставляет последний доступный
  курс и эхом возвращает запрошенную дату в `<date>`. Признак переноса
  курса — нулевое изменение у всех валют разом, см. `RatesDocument`.
"""

from datetime import date
from typing import Final
from xml.etree import ElementTree

import httpx
import structlog
from pydantic import ValidationError
from tenacity import RetryCallState, Retrying, stop_after_attempt
from tenacity.wait import wait_exponential_jitter

from labor_market.errors import (
    RatesUnavailableError,
    SchemaValidationError,
    SourceUnavailableError,
    TransientHTTPError,
)
from labor_market.fx.models import FEED_DATE_FORMAT, RatesDocument, build_document

log: structlog.typing.FilteringBoundLogger = structlog.get_logger(__name__)

SOURCE: Final = "nbk"
ITEM_FIELDS: Final = ("title", "fullname", "description", "quant", "index", "change")
HTTP_SERVER_ERROR: Final = 500


class NbkRatesClient:
    """Курсы за дату. `httpx.Client` инжектится снаружи — в тестах он с respx."""

    def __init__(
        self,
        http: httpx.Client,
        *,
        base_url: str,
        user_agent: str,
        max_attempts: int,
        max_backoff: float = 60.0,
    ) -> None:
        self._http = http
        self._base_url = base_url
        self._headers = {"User-Agent": user_agent, "Accept": "application/xml"}
        self._max_attempts = max_attempts
        self._max_backoff = max_backoff

    def fetch(self, day: date) -> tuple[RatesDocument, list[dict[str, str | None]]]:
        """Курсы за дату плюс сырые строки XML — bronze хранит именно их."""
        body = self._get(day)
        feed_date, items, info = _parse(body, self._url(day))
        if not items:
            raise RatesUnavailableError(day, info or "фид не вернул ни одного <item>")

        try:
            document = build_document(feed_date, items)
        except ValidationError as exc:
            raise SchemaValidationError(SOURCE, self._url(day), str(exc)) from exc

        if document.rate_date != day:
            # Фид всегда возвращает запрошенную дату; расхождение означает,
            # что смысл параметра поменялся, и партиция уедет не туда.
            raise SchemaValidationError(
                SOURCE,
                self._url(day),
                f"запрошена {day.isoformat()}, в теле {document.rate_date.isoformat()}",
            )
        return document, items

    def _url(self, day: date) -> str:
        return f"{self._base_url}?fdate={day.strftime(FEED_DATE_FORMAT)}"

    def _get(self, day: date) -> str:
        params = {"fdate": day.strftime(FEED_DATE_FORMAT)}
        retrying = Retrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=wait_exponential_jitter(initial=1.0, max=self._max_backoff),
            retry=_should_retry,
            before_sleep=self._on_retry,
            reraise=True,
        )
        try:
            body: str = retrying(self._request_once, params)
        except (TransientHTTPError, httpx.TransportError) as exc:
            raise SourceUnavailableError(
                f"nationalbank.kz не ответил за {self._max_attempts} попыток: {exc}"
            ) from exc
        return body

    def _request_once(self, params: dict[str, str]) -> str:
        response = self._http.get(self._base_url, params=params, headers=self._headers)
        if response.status_code >= HTTP_SERVER_ERROR:
            raise TransientHTTPError(response.status_code, str(response.url))
        response.raise_for_status()
        return response.text

    def _on_retry(self, retry_state: RetryCallState) -> None:
        log.warning("fx.retry", attempt=retry_state.attempt_number)


def _should_retry(retry_state: RetryCallState) -> bool:
    outcome = retry_state.outcome
    if outcome is None:
        return False
    return isinstance(outcome.exception(), TransientHTTPError | httpx.TransportError)


def _parse(body: str, url: str) -> tuple[str, list[dict[str, str | None]], str | None]:
    """Разобрать `<rates>`: дата документа, строки `<item>`, текст `<info>`.

    Теги `title` и `description` есть и у документа, и у каждого `<item>`,
    поэтому обход строго по `rates/item`, без `.//`.
    """
    try:
        # S314: ElementTree не разворачивает DTD-сущности (undefined entity даёт
        # ParseError), так что billion laughs здесь не проходит; тянуть defusedxml
        # ради одного разбора фида с фиксированного хоста незачем.
        root = ElementTree.fromstring(body)  # noqa: S314
    except ElementTree.ParseError as exc:
        # Битый fdate приходит телом JSON с HTTP 200 — сюда попадает и он.
        raise SchemaValidationError(SOURCE, url, f"ответ не разобрался как XML: {exc}") from exc

    if root.tag != "rates":
        raise SchemaValidationError(SOURCE, url, f"корневой элемент {root.tag!r}, ожидался 'rates'")

    feed_date = root.findtext("date")
    if not feed_date:
        raise SchemaValidationError(SOURCE, url, "в ответе нет <date>")

    items = [
        {field: element.findtext(field) for field in ITEM_FIELDS}
        for element in root.findall("item")
    ]
    return feed_date, items, root.findtext("info")
