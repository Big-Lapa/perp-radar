"""Events in Kafka in, bars and state in PostgreSQL out.

Needs Docker and is only run when asked for: uv run pytest -m e2e
"""

import time
from collections.abc import Iterator
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from perp_radar import kafka
from perp_radar.events import DeadLetter
from tests.e2e.stack import (
    START,
    Aggregator,
    Kafka,
    Postgres,
    aggregator,
    broker,
    eventually,
    moved,
    postgres,
)
from tests.market import liquidation, ticker, trade

pytestmark = pytest.mark.e2e

BARS = "SELECT * FROM bars_1m ORDER BY ts"
STATE = "SELECT * FROM symbol_state"
# long enough for the service to run into the stopped database several times
OUTAGE = 10


@pytest.fixture
def cluster() -> Iterator[Kafka]:
    with broker() as cluster:
        yield cluster


@pytest.fixture
def database() -> Iterator[Postgres]:
    with postgres() as database:
        yield database


@pytest.fixture
def service(cluster: Kafka, database: Postgres, tmp_path: Path) -> Iterator[Aggregator]:
    with aggregator(cluster, database, tmp_path) as service:
        yield service


def counts(rows: list[dict[str, Any]]) -> list[tuple[int, Decimal]]:
    return [(row["trade_count"], row["volume"]) for row in rows]


def test_events_become_bars_and_state(
    cluster: Kafka, database: Postgres, service: Aggregator
) -> None:
    cluster.send(
        moved(trade(0, "100", "1", "buy"), 1),
        moved(trade(0, "104", "2", "sell"), 2),
        moved(trade(0, "99", "1", "buy"), 50),
        moved(ticker(0, mark="101", index="100"), 30),
        moved(liquidation(0, "long", price="100", qty="2"), 40),
        moved(trade(0, "103", "1", "buy"), 70),
    )
    cluster.send_raw([(kafka.TRADES, b"bybit:BTCUSDT", b"not json")])

    first, second = eventually(
        lambda: database.rows(BARS),
        lambda rows: (
            len(rows) == 2 and rows[0]["mark_close"] is not None and rows[0]["liq_long_usd"] > 0
        ),
    )

    assert (first["ts"], second["ts"]) == (START, START + timedelta(minutes=1))
    assert (first["open"], first["high"], first["low"], first["close"]) == (100, 104, 99, 99)
    assert (first["volume"], first["buy_volume"], first["sell_volume"]) == (4, 2, 2)
    assert (first["liq_long_usd"], first["mark_close"], first["basis"]) == (
        200,
        101,
        Decimal("0.01"),
    )
    assert (second["trade_count"], second["close"]) == (1, 103)

    [state] = eventually(
        lambda: database.rows(STATE),
        lambda rows: len(rows) == 1 and rows[0]["liq_long_1h_usd"] == 200,
    )
    assert (state["symbol"], state["price"]) == ("BTCUSDT", Decimal("100.5"))

    [letter] = cluster.read(kafka.DEAD_LETTERS)
    assert DeadLetter.model_validate_json(letter).payload == "not json"
    assert service.alive, service.output()


def test_restart_of_postgres_is_survived(
    cluster: Kafka, database: Postgres, service: Aggregator
) -> None:
    cluster.send(*(moved(trade(0), second) for second in (1, 2, 3, 70)))
    eventually(lambda: database.rows(BARS), lambda rows: counts(rows)[:1] == [(3, 3)])

    database.stop()
    cluster.send(*(moved(trade(0), second) for second in (4, 5, 6, 71)))
    time.sleep(OUTAGE)
    assert service.alive, service.output()
    database.start()

    eventually(lambda: database.rows(BARS), lambda rows: counts(rows) == [(6, 6), (2, 2)])
    assert service.alive, service.output()
