from dataclasses import replace
from decimal import Decimal
from typing import Any

import pytest

from perp_radar.alerts.rules import Snapshot, Thresholds, evaluate
from tests.alerting import history, snapshot

D = Decimal


def fired(state: Snapshot, thresholds: Thresholds | None = None) -> dict[str, dict[str, Decimal]]:
    findings = evaluate(state, thresholds or Thresholds())
    return {finding.rule: dict(finding.values) for finding in findings}


def test_default_thresholds() -> None:
    thresholds = Thresholds()

    assert (thresholds.basis_z, thresholds.basis_min) == (3.0, D("0.001"))
    assert thresholds.funding == D("0.0005")
    assert (thresholds.liquidation_ratio, thresholds.liquidation_min_usd) == (5, 1_000_000)
    assert thresholds.oi_change == D("0.03")


def test_a_quiet_market_fires_nothing() -> None:
    assert fired(snapshot(history(500), basis_z=0.5)) == {}


def with_basis(basis: str | None, z: float | None) -> Snapshot:
    value = None if basis is None else D(basis)
    return snapshot(history(at={0: {"basis": value}}), basis_z=z)


@pytest.mark.parametrize(("basis", "z"), [("0.001", 3.0), ("-0.001", -3.0), ("0.004", 7.5)])
def test_basis_fires_when_unusual_and_large(basis: str, z: float) -> None:
    values = fired(with_basis(basis, z))["basis"]

    assert values == {"basis": D(basis), "basis_z": D(str(z))}


@pytest.mark.parametrize(
    ("basis", "z"),
    [("0.002", 2.99), ("0.00099", 8.0), ("-0.00099", -8.0), ("0.002", None), (None, 5.0)],
)
def test_basis_needs_both_the_score_and_the_size(basis: str | None, z: float | None) -> None:
    assert fired(with_basis(basis, z)) == {}


def with_funding(rate: str | None) -> Snapshot:
    value = None if rate is None else D(rate)
    return snapshot(history(at={0: {"funding_rate": value}}))


@pytest.mark.parametrize("rate", ["0.0005", "-0.0005", "0.003"])
def test_funding_fires_in_both_directions(rate: str) -> None:
    assert fired(with_funding(rate))["funding"] == {"funding_rate": D(rate)}


@pytest.mark.parametrize("rate", ["0.000499", "-0.000499", "0", None])
def test_ordinary_or_unknown_funding_is_ignored(rate: str | None) -> None:
    assert fired(with_funding(rate)) == {}


def test_zero_funding_threshold_fires_on_any_rate() -> None:
    assert "funding" in fired(with_funding("0.0001"), Thresholds(funding=D("0")))


def liquidations(
    recent_total: str,
    *,
    baseline: str = "100000",
    baseline_minutes: int = 400,
    symbol: str = "BTCUSDT",
) -> Snapshot:
    """The last five minutes sum to `recent_total`, every older one has `baseline`."""
    recent: dict[int, dict[str, Any]] = {back: {"liq_long_usd": D("0")} for back in range(5)}
    recent[0] = {"liq_long_usd": D(recent_total)}
    minutes = history(baseline_minutes + 5, every={"liq_long_usd": D(baseline)}, at=recent)
    return snapshot(minutes, symbol=symbol)


def test_liquidation_spike_over_the_average_of_the_day() -> None:
    # 100k a minute is 500k per five minutes, so 2.5M is exactly five times that
    values = fired(liquidations("2500000"))["liquidations"]

    assert values == {
        "total_usd": 2_500_000,
        "long_usd": 2_500_000,
        "short_usd": 0,
        "average_usd": 500_000,
    }


def test_less_than_five_times_the_average_is_not_a_spike() -> None:
    assert fired(liquidations("2499999")) == {}


@pytest.mark.parametrize(("total", "expected"), [("999999", False), ("1000000", True)])
def test_small_sums_are_not_a_spike_however_quiet_the_day(total: str, expected: bool) -> None:
    assert ("liquidations" in fired(liquidations(total, baseline="0"))) is expected


def test_both_sides_count_together_and_are_reported_apart() -> None:
    minutes = history(
        400,
        at={1: {"liq_long_usd": D("700000")}, 4: {"liq_short_usd": D("600000")}},
    )

    values = fired(snapshot(minutes))["liquidations"]

    assert (values["total_usd"], values["long_usd"], values["short_usd"]) == (
        1_300_000,
        700_000,
        600_000,
    )


def test_the_sixth_minute_back_belongs_to_the_baseline() -> None:
    minutes = history(400, at={5: {"liq_long_usd": D("5000000")}})

    assert fired(snapshot(minutes)) == {}


@pytest.mark.parametrize(("baseline_minutes", "expected"), [(359, False), (360, True)])
def test_liquidations_need_six_hours_of_history(baseline_minutes: int, expected: bool) -> None:
    state = liquidations("9000000", baseline="0", baseline_minutes=baseline_minutes)

    assert ("liquidations" in fired(state)) is expected


def test_minimum_sum_can_differ_by_symbol() -> None:
    thresholds = replace(Thresholds(), liquidation_min_usd_by_symbol={"BTCUSDT": D("5000000")})

    assert fired(liquidations("4000000", baseline="0"), thresholds) == {}
    assert "liquidations" in fired(
        liquidations("4000000", baseline="0", symbol="ETHUSDT"), thresholds
    )


def interest(now: str | None, *, before: dict[int, str | None]) -> Snapshot:
    """`before` maps minutes back to open interest; unlisted older minutes have none."""
    overrides: dict[int, dict[str, Any]] = {
        back: {"open_interest": None if value is None else D(value)}
        for back, value in before.items()
    }
    overrides[0] = {"open_interest": None if now is None else D(now)}
    return snapshot(history(30, every={"open_interest": None}, at=overrides))


@pytest.mark.parametrize(("now", "change"), [("1030", "0.03"), ("970", "-0.03")])
def test_open_interest_jump_over_fifteen_minutes(now: str, change: str) -> None:
    values = fired(interest(now, before={15: "1000"}))["open_interest"]

    assert values == {"change": D(change), "open_interest": D(now), "previous": D("1000")}


@pytest.mark.parametrize("now", ["1029.9", "970.1"])
def test_smaller_change_of_open_interest_is_ignored(now: str) -> None:
    assert fired(interest(now, before={15: "1000"})) == {}


@pytest.mark.parametrize(("back", "expected"), [(16, True), (17, True), (18, False), (14, False)])
def test_open_interest_looks_slightly_further_back_over_a_hole(back: int, expected: bool) -> None:
    assert ("open_interest" in fired(interest("2000", before={back: "1000"}))) is expected


@pytest.mark.parametrize(("now", "before"), [(None, "1000"), ("2000", None), ("2000", "0")])
def test_open_interest_needs_both_ends(now: str | None, before: str | None) -> None:
    assert fired(interest(now, before={15: before})) == {}


def test_several_rules_may_fire_at_once() -> None:
    minutes = history(at={0: {"funding_rate": D("0.001"), "basis": D("0.002")}})

    assert set(fired(snapshot(minutes, basis_z=4.0))) == {"basis", "funding"}
