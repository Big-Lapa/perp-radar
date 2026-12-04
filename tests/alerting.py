"""Builders shared by the alert and notifier tests."""

from collections.abc import Mapping
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID

from perp_radar.alerts.rules import Minute, Snapshot
from perp_radar.events import Alert
from tests.market import MINUTE

ONE_MINUTE = timedelta(minutes=1)


def minute(ts: datetime, **values: Any) -> Minute:
    """A quiet minute: nothing in it comes close to any threshold."""
    defaults: dict[str, Any] = {
        "ts": ts,
        "basis": Decimal("0.0001"),
        "funding_rate": Decimal("0.0001"),
        "open_interest": Decimal("1000"),
        "liq_long_usd": Decimal("0"),
        "liq_short_usd": Decimal("0"),
    }
    return Minute(**(defaults | values))


def history(
    count: int = 30,
    *,
    latest: datetime = MINUTE,
    every: Mapping[str, Any] | None = None,
    at: Mapping[int, Mapping[str, Any]] | None = None,
) -> list[Minute]:
    """`count` minutes ending at `latest`; `at` is keyed by minutes before the latest."""
    overrides = at or {}
    return [
        minute(latest - back * ONE_MINUTE, **{**(every or {}), **overrides.get(back, {})})
        for back in reversed(range(count))
    ]


def snapshot(
    minutes: list[Minute] | None = None,
    *,
    basis_z: float | None = None,
    symbol: str = "BTCUSDT",
) -> Snapshot:
    minutes = history() if minutes is None else minutes
    return Snapshot("bybit", symbol, minutes[-1].ts, basis_z, minutes)


_VALUES = {
    "basis": {"basis": "-0.00123", "basis_z": "-3.5"},
    "funding": {"funding_rate": "0.0006"},
    "liquidations": {
        "total_usd": "2500000",
        "long_usd": "2000000",
        "short_usd": "500000",
        "average_usd": "304878",
    },
    "open_interest": {"change": "-0.042", "open_interest": "95800", "previous": "100000"},
}


def alert(rule: str = "funding", **overrides: Any) -> Alert:
    fields: dict[str, Any] = {
        "id": UUID("00000000-0000-0000-0000-000000000001"),
        "rule": rule,
        "exchange": "bybit",
        "symbol": "BTCUSDT",
        "ts": MINUTE,
        "values": {name: Decimal(value) for name, value in _VALUES[rule].items()},
    }
    return Alert(**(fields | overrides))
