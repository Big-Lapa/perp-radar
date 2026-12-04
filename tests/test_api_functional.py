"""The real application over the real database, without opening a port.

The rows are written the way the aggregator writes them. Skipped without postgres.
"""

from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import httpx
import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar.aggregator.bars import Bar, LiveState, apply, basis_of, new_bar
from perp_radar.api.app import create_app
from perp_radar.api.queries import Queries
from perp_radar.db import Database
from tests.market import at, liquidation, ticker, trade
from tests.test_db import URL, migrated

__all__ = ["migrated"]

UNREACHABLE = "postgresql+asyncpg://perp_radar:perp_radar@127.0.0.1:1/perp_radar_test"
NOW = at(130)


def bar(seconds: float, *prices: str, symbol: str = "BTCUSDT", liquidated: str = "") -> Bar:
    built = new_bar("bybit", symbol, at(seconds))
    for offset, price in enumerate(prices):
        built = apply(built, trade(seconds + offset + 1, price, "2", symbol=symbol), offset)
    if liquidated:
        closed = liquidation(seconds + 40, "long", price="100", qty=liquidated, symbol=symbol)
        built = apply(built, closed, 0)
    return built


def live(symbol: str, mark: str, seconds: float = 120) -> LiveState:
    quote = ticker(seconds, mark=mark, index="100", symbol=symbol)
    return LiveState(
        exchange=quote.exchange,
        symbol=quote.symbol,
        price=quote.last_price,
        mark_price=quote.mark_price,
        index_price=quote.index_price,
        basis=basis_of(quote.mark_price, quote.index_price),
        funding_rate=quote.funding_rate,
        open_interest=quote.open_interest,
        updated_at=quote.event_time,
    )


@pytest.fixture
async def stored(migrated: None) -> None:
    engine = create_async_engine(URL)
    async with engine.begin() as connection:
        await connection.execute(text("TRUNCATE bars_1m, symbol_state"))
    await engine.dispose()
    database = Database(URL)
    await database.save_bars(
        [
            bar(0, "100", "104"),
            bar(60, "103", "99", liquidated="3"),
            bar(60, "50", symbol="ETHUSDT"),
        ]
    )
    await database.save_live([live("BTCUSDT", "101"), live("ETHUSDT", "98")])
    await database.refresh_stats({("bybit", "BTCUSDT"), ("bybit", "ETHUSDT")})
    await database.close()


async def serve(url: str, now: datetime = NOW) -> AsyncIterator[httpx.AsyncClient]:
    queries = Queries(url)
    app = create_app(queries, clock=lambda: now, registry=CollectorRegistry())
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client
    await queries.close()


@pytest.fixture
async def client(stored: None) -> AsyncIterator[httpx.AsyncClient]:
    async for client in serve(URL):
        yield client


@pytest.fixture
async def cut_off() -> AsyncIterator[httpx.AsyncClient]:
    async for client in serve(UNREACHABLE):
        yield client


def symbols(response: httpx.Response) -> list[str]:
    return [item["symbol"] for item in response.json()["items"]]


async def test_state_comes_out_of_the_database(client: httpx.AsyncClient) -> None:
    response = await client.get("/symbols/bybit/btcusdt/state")

    assert response.status_code == 200
    body: dict[str, Any] = response.json()
    assert (body["price"], body["mark_price"], body["basis"]) == ("100.5", "101", "0.01")
    assert body["liq_long_1h_usd"] == "300"
    assert datetime.fromisoformat(body["stats_at"]) == at(60)
    assert body["stale"] is False


async def test_unknown_symbol_is_not_found(client: httpx.AsyncClient) -> None:
    assert (await client.get("/symbols/bybit/DOGEUSDT/state")).status_code == 404


async def test_minute_bars(client: httpx.AsyncClient) -> None:
    response = await client.get("/symbols/bybit/BTCUSDT/bars", params={"tf": "1m"})

    found = response.json()["bars"]
    assert [datetime.fromisoformat(item["ts"]) for item in found] == [at(0), at(60)]
    assert [(item["open"], item["close"], item["volume"]) for item in found] == [
        ("100", "104", "4"),
        ("103", "99", "4"),
    ]


async def test_hour_bar_is_built_from_the_minutes(client: httpx.AsyncClient) -> None:
    response = await client.get(
        "/symbols/bybit/BTCUSDT/bars",
        params={"tf": "1h", "from": at(0).isoformat(), "to": at(3600).isoformat()},
    )

    [hour] = response.json()["bars"]
    assert (hour["open"], hour["high"], hour["low"], hour["close"]) == ("100", "104", "99", "99")
    assert (hour["volume"], hour["trade_count"], hour["minutes"]) == ("8", 4, 2)
    assert hour["liq_long_usd"] == "300"


async def test_screener_ranks_by_the_stored_values(client: httpx.AsyncClient) -> None:
    by_liquidations = await client.get("/screener", params={"sort": "liq_1h", "order": "desc"})
    first_only = await client.get("/screener", params={"sort": "liq_1h", "limit": 1})
    elsewhere = await client.get("/screener", params={"exchange": "binance"})

    assert symbols(by_liquidations) == ["BTCUSDT", "ETHUSDT"]
    assert symbols(first_only) == ["BTCUSDT"]
    assert symbols(elsewhere) == []


async def test_screener_leaves_out_old_states(stored: None) -> None:
    async for client in serve(URL, now=at(600)):
        fresh = await client.get("/screener")
        everything = await client.get("/screener", params={"include_stale": True})

        assert symbols(fresh) == []
        assert sorted(symbols(everything)) == ["BTCUSDT", "ETHUSDT"]


async def test_health_and_metrics_report_the_age_of_the_data(client: httpx.AsyncClient) -> None:
    health = await client.get("/health")
    metrics = await client.get("/metrics")

    assert health.json() == {"status": "ok", "data_age_seconds": {"bybit": 10.0, "binance": None}}
    assert 'api_data_age_seconds{exchange="bybit"} 10.0' in metrics.text


@pytest.mark.parametrize(
    "path",
    ["/symbols/bybit/BTCUSDT/state", "/symbols/bybit/BTCUSDT/bars?tf=1m", "/screener"],
)
async def test_requests_fail_cleanly_without_the_database(
    cut_off: httpx.AsyncClient, path: str
) -> None:
    response = await cut_off.get(path)

    assert response.status_code == 503
    assert response.json() == {"detail": "database is unavailable"}


async def test_health_without_the_database(cut_off: httpx.AsyncClient) -> None:
    health = await cut_off.get("/health")
    metrics = await cut_off.get("/metrics")

    assert (health.status_code, health.json()["status"]) == (503, "unavailable")
    assert metrics.status_code == 200
