"""Events shared by all services, normalized across exchanges."""

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

Exchange = Literal["bybit", "binance"]
PositiveDecimal = Annotated[Decimal, Field(gt=0)]
NonNegativeDecimal = Annotated[Decimal, Field(ge=0)]
NonEmptyStr = Annotated[str, Field(min_length=1)]


class Event(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    exchange: Exchange
    symbol: NonEmptyStr
    event_time: AwareDatetime
    received_at: AwareDatetime
    event_id: NonEmptyStr

    @property
    def key(self) -> str:
        return f"{self.exchange}:{self.symbol}"


class Trade(Event):
    price: PositiveDecimal
    qty: PositiveDecimal
    side: Literal["buy", "sell"]  # taker side
    trade_id: NonEmptyStr


class Ticker(Event):
    mark_price: PositiveDecimal
    index_price: PositiveDecimal
    last_price: PositiveDecimal
    funding_rate: Decimal
    next_funding_time: AwareDatetime
    open_interest: NonNegativeDecimal


class Liquidation(Event):
    side: Literal["long", "short"]  # the position that was closed
    price: PositiveDecimal
    qty: PositiveDecimal


class DeadLetter(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    # unknown when a record on a topic cannot be attributed to anyone
    exchange: Exchange | Literal["unknown"]
    stream: str
    payload: str
    error: str
    received_at: AwareDatetime
