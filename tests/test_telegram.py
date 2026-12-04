import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any

import httpx
import pytest

from perp_radar.notifier.telegram import Rejected, RetryLater, Telegram, format_alert
from tests.alerting import alert

TOKEN = "123456:test-token"


@pytest.mark.parametrize(
    ("rule", "lines"),
    [
        ("basis", ["Basis: bybit BTCUSDT", "basis -0.123%, z -3.5"]),
        ("funding", ["Funding: bybit BTCUSDT", "funding +0.0600% per interval"]),
        (
            "liquidations",
            [
                "Liquidations: bybit BTCUSDT",
                "$2,500,000 in 5m, 8.2x the 24h average",
                "longs $2,000,000, shorts $500,000",
            ],
        ),
        ("open_interest", ["Open interest: bybit BTCUSDT", "-4.20% in 15m, now 95,800"]),
    ],
)
def test_message_text(rule: str, lines: list[str]) -> None:
    assert format_alert(alert(rule)) == "\n".join([*lines, "2026-01-15 12:00 UTC"])


def test_spike_after_a_day_without_liquidations() -> None:
    values = alert("liquidations").values | {"average_usd": Decimal("0")}

    text = format_alert(alert("liquidations", values=values))

    assert "$2,500,000 in 5m, none in the 24h before" in text


def telegram(handler: Callable[[httpx.Request], httpx.Response]) -> Telegram:
    client = httpx.AsyncClient(
        base_url="https://telegram.test", transport=httpx.MockTransport(handler)
    )
    return Telegram(client, token=TOKEN, chat_id="42")


def answer(status: int, **body: Any) -> Callable[[httpx.Request], httpx.Response]:
    return lambda request: httpx.Response(status, json={"ok": status == 200} | body)


async def test_message_is_posted_to_the_chat() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"ok": True, "result": {}})

    await telegram(handler).send("hello")

    [request] = requests
    assert (request.method, request.url.path) == ("POST", f"/bot{TOKEN}/sendMessage")
    assert json.loads(request.content) == {"chat_id": "42", "text": "hello"}


async def test_rate_limit_says_how_long_to_wait() -> None:
    send = telegram(answer(429, parameters={"retry_after": 17})).send

    with pytest.raises(RetryLater) as raised:
        await send("hello")

    assert raised.value.delay == 17


@pytest.mark.parametrize(
    ("status", "description"),
    [
        (500, "Internal Server Error"),
        (502, "Bad Gateway"),
        # a wrong token or chat is our configuration, the message is not to blame
        (401, "Unauthorized"),
        (403, "Forbidden: bot was blocked by the user"),
        (404, "Not Found"),
        (400, "Bad Request: chat not found"),
    ],
)
async def test_failures_worth_repeating(status: int, description: str) -> None:
    with pytest.raises(RetryLater) as raised:
        await telegram(answer(status, description=description)).send("hello")

    assert raised.value.delay is None
    assert str(status) in str(raised.value)


async def test_network_error_is_worth_repeating() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot connect to {request.url}", request=request)

    with pytest.raises(RetryLater) as raised:
        await telegram(handler).send("hello")

    assert TOKEN not in str(raised.value)


async def test_answer_that_is_not_json_is_worth_repeating() -> None:
    send = telegram(lambda request: httpx.Response(502, text="<html>")).send

    with pytest.raises(RetryLater):
        await send("hello")


async def test_message_telegram_will_never_accept() -> None:
    send = telegram(answer(400, description="Bad Request: message is too long")).send

    with pytest.raises(Rejected, match="message is too long"):
        await send("hello")
