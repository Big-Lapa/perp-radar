"""The arithmetic of the load test: the recording format, the lag and the checks."""

from collections.abc import Iterator
from decimal import Decimal

import pytest

from perp_radar import kafka
from perp_radar.events import DeadLetter, Liquidation, Ticker, Trade
from perp_radar.kafka import to_record
from tests.market import at, liquidation, ticker, trade
from tools.loadtest import (
    Recorded,
    Sample,
    Totals,
    consumer_lag,
    dead_totals,
    from_line,
    merge,
    problems,
    recorded_totals,
    summarize,
    to_line,
)


def recorded(event: Trade | Ticker | Liquidation, ts: int = 0) -> Recorded:
    record = to_record(event)
    return Recorded(record.topic, record.key, record.value, ts)


def stamped(*times: int) -> list[Recorded]:
    return [Recorded(kafka.TRADES, b"bybit:BTCUSDT", str(ts).encode(), ts) for ts in times]


def late(event: Trade | Liquidation) -> DeadLetter:
    record = to_record(event)
    return DeadLetter(
        exchange=event.exchange,
        stream=record.topic,
        payload=record.value.decode(),
        error="late",
        received_at=at(0),
    )


def test_record_survives_a_round_trip_through_one_line() -> None:
    original = Recorded(
        kafka.TRADES, b"bybit:BTCUSDT", b'{"note": "a\\nb \xc2\xb5"}', 1700000000123
    )

    line = to_line(original)

    assert "\n" not in line
    assert from_line(line + "\n") == original


def test_partitions_are_merged_by_time() -> None:
    merged = merge([stamped(1, 4, 6), stamped(2, 3), stamped(5)])

    assert [record.ts for record in merged] == [1, 2, 3, 4, 5, 6]


def test_order_within_a_partition_wins_over_the_timestamps() -> None:
    # producer timestamps may step back, the offsets of a partition may not
    merged = list(merge([stamped(10, 8, 12), stamped(9, 11)]))

    assert [record.ts for record in merged] == [9, 10, 8, 11, 12]


def test_merging_reads_no_more_than_is_asked_for() -> None:
    def endless() -> Iterator[Recorded]:
        ts = 0
        while True:
            yield stamped(ts)[0]
            ts += 1

    merged = merge([endless()])

    assert [next(merged).ts for _ in range(3)] == [0, 1, 2]


def test_lag_is_what_the_group_has_not_committed() -> None:
    ends = {(kafka.TRADES, 0): 100, (kafka.TRADES, 1): 50, (kafka.TICKERS, 0): 7}
    committed = {(kafka.TRADES, 0): 60, (kafka.TRADES, 1): None}

    assert consumer_lag(ends, committed) == 40 + 50 + 7


def test_speed_over_the_whole_run_and_once_it_got_going() -> None:
    samples = [Sample(0, 1000), Sample(1, 1000), Sample(2, 800), Sample(3, 500), Sample(4, 0)]

    summary = summarize(1000, [*samples, Sample(5, 0)])

    assert (summary.total, summary.seconds) == (1000, 4)
    assert summary.events_per_second == 250
    # without the start of the process: 800 events between the first progress and the end
    assert summary.steady_events_per_second == 400
    assert summary.samples[:2] == (Sample(0, 1000), Sample(1, 1000))


def test_no_steady_speed_when_one_sample_saw_everything() -> None:
    summary = summarize(1000, [Sample(0, 1000), Sample(1, 1000), Sample(2, 0)])

    assert summary.events_per_second == 500
    assert summary.steady_events_per_second is None


def test_a_run_that_never_caught_up_has_no_result() -> None:
    with pytest.raises(ValueError, match="not drained"):
        summarize(1000, [Sample(0, 1000), Sample(1, 400)])


def test_totals_of_a_recording() -> None:
    records = [
        recorded(trade(1, qty="2")),
        recorded(trade(2, qty="0.5")),
        recorded(liquidation(3, price="100", qty="3")),
        recorded(ticker(4)),
    ]

    assert recorded_totals(records) == Totals(2, Decimal("2.5"), Decimal("300"))


def test_totals_of_the_dead_letters() -> None:
    letters = [late(trade(1, qty="2")), late(liquidation(2, price="10", qty="3"))]
    unreadable = DeadLetter(
        exchange="bybit", stream=kafka.TRADES, payload="junk", error="bad", received_at=at(0)
    )

    assert dead_totals([*letters, unreadable]) == Totals(2, Decimal("2"), Decimal("30"))


def test_everything_accounted_for() -> None:
    expected = Totals(10, Decimal("25"), Decimal("300"))
    stored = Totals(9, Decimal("23"), Decimal("300"))
    dead = Totals(1, Decimal("2"), Decimal("0"))

    assert problems(expected, stored, dead) == []


@pytest.mark.parametrize(
    ("stored", "word"),
    [
        (Totals(9, Decimal("25"), Decimal("300")), "trades"),
        (Totals(11, Decimal("25"), Decimal("300")), "trades"),
        (Totals(10, Decimal("24"), Decimal("300")), "volume"),
        (Totals(10, Decimal("25"), Decimal("600")), "liquidations"),
    ],
)
def test_lost_or_doubled_events_are_reported(stored: Totals, word: str) -> None:
    expected = Totals(10, Decimal("25"), Decimal("300"))

    [problem] = problems(expected, stored, Totals(0, Decimal("0"), Decimal("0")))

    assert word in problem
