"""Which rules the newest minute of a symbol trips. Thresholds are fractions, not percent."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal

from perp_radar.events import Exchange, RuleName

_LIQUIDATION_WINDOW = timedelta(minutes=5)
# six hours of minutes before the window, or the average means little
_LIQUIDATION_MIN_BASELINE = 360
_OI_SPAN = timedelta(minutes=15)
_OI_TOLERANCE = timedelta(minutes=2)

Values = dict[str, Decimal]


@dataclass(frozen=True)
class Minute:
    ts: datetime
    basis: Decimal | None
    funding_rate: Decimal | None
    open_interest: Decimal | None
    liq_long_usd: Decimal
    liq_short_usd: Decimal


@dataclass(frozen=True)
class Snapshot:
    exchange: Exchange
    symbol: str
    # the minute being judged
    ts: datetime
    basis_z: float | None
    # up to a day of minutes in time order, ending with `ts`
    history: Sequence[Minute]


@dataclass(frozen=True)
class Thresholds:
    basis_z: float = 3.0
    basis_min: Decimal = Decimal("0.001")
    funding: Decimal = Decimal("0.0005")
    liquidation_ratio: Decimal = Decimal("5")
    liquidation_min_usd: Decimal = Decimal("1000000")
    liquidation_min_usd_by_symbol: Mapping[str, Decimal] = field(default_factory=dict)
    oi_change: Decimal = Decimal("0.03")


@dataclass(frozen=True)
class Finding:
    rule: RuleName
    values: Values


def evaluate(snapshot: Snapshot, thresholds: Thresholds) -> list[Finding]:
    current = next((m for m in reversed(snapshot.history) if m.ts == snapshot.ts), None)
    if current is None:
        return []
    results: list[tuple[RuleName, Values | None]] = [
        ("basis", _basis(current, snapshot.basis_z, thresholds)),
        ("funding", _funding(current, thresholds)),
        ("liquidations", _liquidations(snapshot, thresholds)),
        ("open_interest", _open_interest(current, snapshot.history, thresholds)),
    ]
    return [Finding(rule, values) for rule, values in results if values is not None]


def _basis(current: Minute, z: float | None, thresholds: Thresholds) -> Values | None:
    if current.basis is None or z is None:
        return None
    # an unusual score alone fires on moves smaller than the fees
    if abs(z) < thresholds.basis_z or abs(current.basis) < thresholds.basis_min:
        return None
    return {"basis": current.basis, "basis_z": Decimal(str(z))}


def _funding(current: Minute, thresholds: Thresholds) -> Values | None:
    rate = current.funding_rate
    if rate is None or abs(rate) < thresholds.funding:
        return None
    return {"funding_rate": rate}


def _liquidations(snapshot: Snapshot, thresholds: Thresholds) -> Values | None:
    start = snapshot.ts - _LIQUIDATION_WINDOW
    recent = [m for m in snapshot.history if m.ts > start]
    baseline = [m for m in snapshot.history if m.ts <= start]
    if len(baseline) < _LIQUIDATION_MIN_BASELINE:
        return None
    long = sum((m.liq_long_usd for m in recent), Decimal(0))
    short = sum((m.liq_short_usd for m in recent), Decimal(0))
    total = long + short
    before = sum((m.liq_long_usd + m.liq_short_usd for m in baseline), Decimal(0))
    window_minutes = _LIQUIDATION_WINDOW // timedelta(minutes=1)
    average = before * window_minutes / len(baseline)
    minimum = thresholds.liquidation_min_usd_by_symbol.get(
        snapshot.symbol, thresholds.liquidation_min_usd
    )
    if total < minimum or total < thresholds.liquidation_ratio * average:
        return None
    return {"total_usd": total, "long_usd": long, "short_usd": short, "average_usd": average}


def _open_interest(
    current: Minute, history: Sequence[Minute], thresholds: Thresholds
) -> Values | None:
    newest = current.ts - _OI_SPAN
    previous = next(
        (
            m.open_interest
            for m in reversed(history)
            if newest - _OI_TOLERANCE <= m.ts <= newest and m.open_interest is not None
        ),
        None,
    )
    if current.open_interest is None or not previous:
        return None
    change = current.open_interest / previous - 1
    if abs(change) < thresholds.oi_change:
        return None
    return {"change": change, "open_interest": current.open_interest, "previous": previous}
