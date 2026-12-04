"""Conversions shared by the exchange parsers."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from pydantic import TypeAdapter

from perp_radar.events import (
    DeadLetter,
    Liquidation,
    NonNegativeDecimal,
    PositiveDecimal,
    Ticker,
    Trade,
)

Parsed = Trade | Ticker | Liquidation | DeadLetter

# anything a malformed payload can raise; pydantic errors are ValueErrors
BAD_DATA = (KeyError, TypeError, ValueError, OverflowError)

to_positive = TypeAdapter(PositiveDecimal).validate_python
to_non_negative = TypeAdapter(NonNegativeDecimal).validate_python
to_decimal = TypeAdapter(Decimal).validate_python

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def from_ms(value: Any) -> datetime:
    return _EPOCH + timedelta(milliseconds=int(value))
