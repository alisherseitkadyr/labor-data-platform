"""Разбор фида Нацбанка. Сети нет — respx поверх живых XML-фикстур."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import respx

from labor_market.errors import (
    RatesUnavailableError,
    SchemaValidationError,
    SourceUnavailableError,
)
from labor_market.fx.client import NbkRatesClient
from labor_market.fx.models import RatesDocument

FEED_URL = "https://nbk.test/rss/get_rates.cfm"
FIXTURES = Path(__file__).parent.parent / "fixtures" / "nbk"

BUSINESS_DAY = date(2026, 8, 18)
CARRIED_DAY = date(2026, 8, 17)


def fixture(name: str) -> str:
    return (FIXTURES / f"{name}.xml").read_text(encoding="utf-8")


def client(http: httpx.Client, *, max_attempts: int = 2) -> NbkRatesClient:
    return NbkRatesClient(
        http,
        base_url=FEED_URL,
        user_agent="labor-market-tests/0.1",
        max_attempts=max_attempts,
        max_backoff=0.0,
    )


def fetch(name: str, day: date) -> tuple[RatesDocument, list[dict[str, str | None]]]:
    respx.get(FEED_URL).mock(return_value=httpx.Response(200, text=fixture(name)))
    with httpx.Client() as http:
        return client(http).fetch(day)


@respx.mock
def test_parses_a_business_day():
    document, raw = fetch("business_day", BUSINESS_DAY)

    assert document.rate_date == BUSINESS_DAY
    assert len(document.items) == len(raw) == 48
    codes = {item.currency for item in document.items}
    assert {"USD", "EUR", "RUB", "AMD"} <= codes


@respx.mock
def test_fdate_is_sent_in_the_feed_format_not_iso():
    route = respx.get(FEED_URL).mock(return_value=httpx.Response(200, text=fixture("business_day")))
    with httpx.Client() as http:
        client(http).fetch(BUSINESS_DAY)

    assert route.calls.last.request.url.params["fdate"] == "18.08.2026"


@respx.mock
def test_quant_is_kept_raw_for_later_division():
    document, _ = fetch("business_day", BUSINESS_DAY)
    dram = next(item for item in document.items if item.currency == "AMD")

    # 12.65 тенге дают 10 драмов — не один.
    assert (dram.rate, dram.quant) == (Decimal("12.65"), 10)


@respx.mock
def test_business_day_is_not_carried_forward():
    document, _ = fetch("business_day", BUSINESS_DAY)

    assert all(item.change != 0 for item in document.items)
    assert document.is_carried_forward is False


@respx.mock
def test_partially_frozen_day_is_not_carried_forward():
    """Ради этого признак дневной, а не валютный.

    14.08.2026: 8 валют из 48 не двинулись, остальные двинулись. Правило
    «change == 0 → курс перенесён» на уровне валюты пометило бы эти восемь
    ложно; правило «все разом» — нет.
    """
    document, _ = fetch("partially_frozen", date(2026, 8, 14))

    frozen = [item for item in document.items if item.change == 0]
    assert 0 < len(frozen) < len(document.items)
    assert document.is_carried_forward is False


@respx.mock
def test_day_without_recalculation_is_flagged_carried_forward():
    document, _ = fetch("carried_forward", CARRIED_DAY)

    assert all(item.change == 0 for item in document.items)
    assert all(item.index is None for item in document.items)
    assert document.is_carried_forward is True


@respx.mock
def test_date_without_data_is_an_error_not_an_empty_day():
    """HTTP 200 и валидный <rates> — но с <info> вместо <item>."""
    with pytest.raises(RatesUnavailableError, match="информации нет"):
        fetch("no_data", date(2030, 1, 1))


@respx.mock
def test_json_error_body_is_a_schema_error():
    """Битый fdate фид отдаёт телом JSON с кодом 200."""
    with pytest.raises(SchemaValidationError, match="не разобрался как XML"):
        fetch("malformed", BUSINESS_DAY)


@respx.mock
def test_date_mismatch_breaks_the_run():
    # Фид всегда эхом возвращает запрошенную дату: расхождение означает,
    # что смысл fdate поменялся, и партиция уедет не туда.
    with pytest.raises(SchemaValidationError, match="в теле"):
        fetch("business_day", date(2026, 8, 19))


@respx.mock
def test_renamed_field_fails_validation_instead_of_emptying_the_rate():
    broken = (
        fixture("business_day")
        .replace("<description>", "<rate>")
        .replace("</description>", "</rate>")
    )
    respx.get(FEED_URL).mock(return_value=httpx.Response(200, text=broken))
    with httpx.Client() as http, pytest.raises(SchemaValidationError):
        client(http).fetch(BUSINESS_DAY)


@respx.mock
def test_document_level_title_is_not_mistaken_for_a_currency():
    """У <rates> и у <item> одинаковые теги title/description — обход строгий."""
    document, _ = fetch("business_day", BUSINESS_DAY)

    assert not any(item.currency.startswith("Official") for item in document.items)


@respx.mock
def test_server_error_is_retried_then_reported():
    route = respx.get(FEED_URL).mock(return_value=httpx.Response(503))
    with httpx.Client() as http, pytest.raises(SourceUnavailableError):
        client(http, max_attempts=3).fetch(BUSINESS_DAY)

    assert route.call_count == 3
