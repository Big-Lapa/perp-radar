"""Message texts and the one Bot API call that sends them."""

from collections.abc import Callable, Mapping
from datetime import UTC
from decimal import Decimal
from typing import Any

import httpx

from perp_radar.config import Settings
from perp_radar.events import Alert, RuleName


class RetryLater(Exception):
    """The same message may well go through later."""

    def __init__(self, reason: str, delay: float | None = None) -> None:
        super().__init__(reason)
        # seconds telegram asked us to wait
        self.delay = delay


class Rejected(Exception):
    """Telegram will never accept this message."""


def credentials(settings: Settings) -> tuple[str, str]:
    token = settings.telegram_bot_token
    secret = token.get_secret_value() if token else ""
    chat = settings.telegram_chat_id or ""
    missing = [
        name
        for name, value in (("TELEGRAM_BOT_TOKEN", secret), ("TELEGRAM_CHAT_ID", chat))
        if not value
    ]
    if missing:
        raise ValueError(f"set in .env: {', '.join(missing)}")
    return secret, chat


def _basis(v: Mapping[str, Decimal]) -> list[str]:
    return [f"basis {v['basis'] * 100:+.3f}%, z {v['basis_z']:+.1f}"]


def _funding(v: Mapping[str, Decimal]) -> list[str]:
    return [f"funding {v['funding_rate'] * 100:+.4f}% per interval"]


def _liquidations(v: Mapping[str, Decimal]) -> list[str]:
    average = v["average_usd"]
    compared = f"{v['total_usd'] / average:.1f}x the 24h average" if average else None
    return [
        f"${v['total_usd']:,.0f} in 5m, {compared or 'none in the 24h before'}",
        f"longs ${v['long_usd']:,.0f}, shorts ${v['short_usd']:,.0f}",
    ]


def _open_interest(v: Mapping[str, Decimal]) -> list[str]:
    return [f"{v['change'] * 100:+.2f}% in 15m, now {v['open_interest']:,.0f}"]


_TEXTS: dict[RuleName, tuple[str, Callable[[Mapping[str, Decimal]], list[str]]]] = {
    "basis": ("Basis", _basis),
    "funding": ("Funding", _funding),
    "liquidations": ("Liquidations", _liquidations),
    "open_interest": ("Open interest", _open_interest),
}


def format_alert(alert: Alert) -> str:
    """Raises KeyError when the alert lacks a value its rule needs."""
    title, body = _TEXTS[alert.rule]
    return "\n".join(
        [
            f"{title}: {alert.exchange} {alert.symbol}",
            *body(alert.values),
            f"{alert.ts.astimezone(UTC):%Y-%m-%d %H:%M} UTC",
        ]
    )


class Telegram:
    def __init__(self, client: httpx.AsyncClient, *, token: str, chat_id: str) -> None:
        self._client = client
        self._path = f"/bot{token}/sendMessage"
        self._chat_id = chat_id

    async def send(self, text: str) -> None:
        try:
            response = await self._client.post(
                self._path, json={"chat_id": self._chat_id, "text": text}
            )
        except httpx.HTTPError as error:
            # the original message and traceback may quote the url, which holds the token
            raise RetryLater(type(error).__name__) from None
        body = _body(response)
        if response.status_code == 200 and body.get("ok"):
            return
        description = str(body.get("description", ""))
        reason = f"{response.status_code} {description}".strip()
        # any other refusal is about our setup or their servers, not about this message
        if response.status_code == 400 and "chat not found" not in description:
            raise Rejected(reason)
        delay = (body.get("parameters") or {}).get("retry_after")
        raise RetryLater(reason, delay=delay)


def _body(response: httpx.Response) -> dict[str, Any]:
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}
