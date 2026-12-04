from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from prometheus_client import CollectorRegistry

from perp_radar.api.app import create_app
from perp_radar.api.queries import Order, ScreenerSort
from perp_radar.api.timeframes import Timeframe
from tests.api import NOW, FakeStore, ago, candle, symbol_state

STATE = "/symbols/bybit/BTCUSDT/state"
BARS = "/symbols/bybit/BTCUSDT/bars"
STATE_ROUTE = "/symbols/{exchange}/{symbol}/state"


@pytest.fixture
def store() -> FakeStore:
    store = FakeStore()
    store.add(symbol_state())
    return store


@pytest.fixture
def registry() -> CollectorRegistry:
    return CollectorRegistry()


@pytest.fixture
async def client(store: FakeStore, registry: CollectorRegistry) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(store, clock=lambda: NOW, registry=registry)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield client


def moment(value: str) -> datetime:
    return datetime.fromisoformat(value)


async def test_state_of_a_symbol(client: httpx.AsyncClient) -> None:
    response = await client.get(STATE)

    assert response.status_code == 200
    body = response.json()
    # decimals travel as strings, so nothing is rounded on the way
    assert body["price"] == "96500.10"
    assert body["mark_price"] == "96501.00"
    assert body["liq_long_1h_usd"] == "1500.5"
    assert (body["basis_z"], body["oi_change_1h"]) == (2.5, -0.03)
    assert (body["exchange"], body["symbol"]) == ("bybit", "BTCUSDT")
    assert moment(body["updated_at"]) == ago(1)
    assert body["stale"] is False


async def test_symbol_may_be_written_in_lower_case(client: httpx.AsyncClient) -> None:
    response = await client.get("/symbols/bybit/btcusdt/state")

    assert response.json()["symbol"] == "BTCUSDT"


@pytest.mark.parametrize(("updated_at", "stale"), [(ago(60), False), (ago(61), True), (None, True)])
async def test_old_state_is_still_returned_but_marked(
    client: httpx.AsyncClient, store: FakeStore, updated_at: datetime | None, stale: bool
) -> None:
    store.add(symbol_state(updated_at=updated_at))

    response = await client.get(STATE)

    assert response.status_code == 200
    assert response.json()["stale"] is stale


async def test_freshness_window_is_configurable(store: FakeStore) -> None:
    store.add(symbol_state(updated_at=ago(10)))
    app = create_app(
        store, stale_after=timedelta(seconds=5), clock=lambda: NOW, registry=CollectorRegistry()
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(STATE)

    assert response.json()["stale"] is True


async def test_unknown_values_are_null(client: httpx.AsyncClient, store: FakeStore) -> None:
    store.add(symbol_state(basis_z=None, oi_change_1h=None, price=None))

    body = (await client.get(STATE)).json()

    assert (body["basis_z"], body["oi_change_1h"], body["price"]) == (None, None, None)


@pytest.mark.parametrize("path", ["state", "bars?tf=1m"])
async def test_unknown_symbol_is_not_found(client: httpx.AsyncClient, path: str) -> None:
    response = await client.get(f"/symbols/bybit/NOSUCHUSDT/{path}")

    assert response.status_code == 404


@pytest.mark.parametrize("path", ["state", "bars?tf=1m"])
async def test_unknown_exchange_is_invalid(client: httpx.AsyncClient, path: str) -> None:
    response = await client.get(f"/symbols/okx/BTCUSDT/{path}")

    assert response.status_code == 422


async def test_bars_come_with_the_range_that_was_actually_read(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.stored_candles = [candle()]
    params = {"tf": "4h", "from": "2026-01-15T09:10:00Z", "to": "2026-01-15T11:00:00Z"}

    response = await client.get(BARS, params=params)

    assert response.status_code == 200
    body = response.json()
    assert (body["exchange"], body["symbol"], body["tf"]) == ("bybit", "BTCUSDT", "4h")
    assert moment(body["from"]) == datetime(2026, 1, 15, 8, 0, tzinfo=UTC)
    assert moment(body["to"]) == datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
    [bar] = body["bars"]
    assert moment(bar["ts"]) == datetime(2026, 1, 15, 8, 0, tzinfo=UTC)
    assert (bar["open"], bar["close"], bar["volume"]) == ("96000.5", "96500.10", "12.345")
    assert (bar["trade_count"], bar["minutes"]) == (321, 197)
    assert store.candle_calls == [
        (
            "bybit",
            "BTCUSDT",
            Timeframe.H4,
            datetime(2026, 1, 15, 8, 0, tzinfo=UTC),
            datetime(2026, 1, 15, 12, 0, tzinfo=UTC),
        )
    ]


async def test_bars_without_a_range_end_with_the_running_interval(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    await client.get(BARS, params={"tf": "1h"})

    [(_, _, _, start, end)] = store.candle_calls
    assert end == datetime(2026, 1, 15, 13, 0, tzinfo=UTC)
    assert end - start == timedelta(hours=500)


async def test_known_symbol_without_bars_gives_an_empty_list(client: httpx.AsyncClient) -> None:
    response = await client.get(BARS, params={"tf": "1m"})

    assert response.status_code == 200
    assert response.json()["bars"] == []


async def test_bar_without_trades_has_null_prices(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.stored_candles = [candle(open=None, high=None, low=None, close=None)]

    [bar] = (await client.get(BARS, params={"tf": "1m"})).json()["bars"]

    assert (bar["open"], bar["close"]) == (None, None)


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"tf": "15m"},
        {"tf": "1m", "from": "yesterday"},
        {"tf": "1m", "from": "2026-01-15T09:00:00"},
        {"tf": "1m", "from": "2026-01-15T10:00:00Z", "to": "2026-01-15T09:00:00Z"},
        {"tf": "1m", "from": "2026-01-01T00:00:00Z"},
    ],
    ids=["no tf", "unknown tf", "not a time", "no zone", "backwards", "too long"],
)
async def test_bad_bars_request_is_refused_without_a_query(
    client: httpx.AsyncClient, store: FakeStore, params: dict[str, str]
) -> None:
    response = await client.get(BARS, params=params)

    assert response.status_code == 422
    assert store.candle_calls == []


async def test_screener_defaults(client: httpx.AsyncClient, store: FakeStore) -> None:
    response = await client.get("/screener")

    assert response.status_code == 200
    assert store.screener_calls == [
        {
            "sort": ScreenerSort.BASIS_Z,
            "order": Order.ABS,
            "limit": 20,
            "exchange": None,
            "fresh_after": ago(60),
        }
    ]


async def test_screener_passes_its_parameters_on(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    params = {"sort": "liq_1h", "order": "asc", "limit": "200", "exchange": "binance"}

    await client.get("/screener", params=params)

    [call] = store.screener_calls
    assert (call["sort"], call["order"]) == (ScreenerSort.LIQ_1H, Order.ASC)
    assert (call["limit"], call["exchange"]) == (200, "binance")


async def test_screener_can_show_stale_rows(client: httpx.AsyncClient, store: FakeStore) -> None:
    store.screened = [symbol_state(updated_at=ago(3600)), symbol_state(symbol="ETHUSDT")]

    response = await client.get("/screener", params={"include_stale": "true"})

    assert store.screener_calls[0]["fresh_after"] is None
    items = response.json()["items"]
    assert [(i["symbol"], i["stale"]) for i in items] == [("BTCUSDT", True), ("ETHUSDT", False)]


@pytest.mark.parametrize(
    "params",
    [
        {"sort": "price"},
        {"order": "up"},
        {"limit": "0"},
        {"limit": "201"},
        {"exchange": "okx"},
    ],
)
async def test_bad_screener_request_is_refused(
    client: httpx.AsyncClient, store: FakeStore, params: dict[str, str]
) -> None:
    response = await client.get("/screener", params=params)

    assert response.status_code == 422
    assert store.screener_calls == []


@pytest.mark.parametrize("path", [STATE, f"{BARS}?tf=1m", "/screener"])
async def test_database_outage_is_reported_as_unavailable(
    client: httpx.AsyncClient, store: FakeStore, path: str
) -> None:
    store.down = True

    response = await client.get(path)

    assert response.status_code == 503


async def test_health_reports_the_age_of_the_data(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.updates = {"bybit": ago(3)}

    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "data_age_seconds": {"bybit": 3.0, "binance": None}}


async def test_old_data_does_not_make_the_api_unhealthy(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.updates = {"bybit": ago(86400), "binance": ago(86400)}

    assert (await client.get("/health")).status_code == 200


async def test_health_fails_without_the_database(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.down = True

    response = await client.get("/health")

    assert response.status_code == 503
    assert response.json()["status"] == "unavailable"


def sample(registry: CollectorRegistry, name: str, **labels: str) -> Any:
    return registry.get_sample_value(name, labels)


async def test_requests_are_counted_by_route_not_by_path(
    client: httpx.AsyncClient, registry: CollectorRegistry
) -> None:
    await client.get(STATE)
    await client.get("/symbols/bybit/NOSUCHUSDT/state")

    labels = {"method": "GET", "route": STATE_ROUTE}
    assert sample(registry, "api_requests_total", status="200", **labels) == 1
    assert sample(registry, "api_requests_total", status="404", **labels) == 1
    assert sample(registry, "api_request_seconds_count", route=STATE_ROUTE) == 2


async def test_unknown_paths_share_one_label(
    client: httpx.AsyncClient, registry: CollectorRegistry
) -> None:
    await client.get("/nothing/here")
    await client.get("/nor/here")

    labels = {"method": "GET", "route": "unmatched", "status": "404"}
    assert sample(registry, "api_requests_total", **labels) == 2


async def test_metrics_include_the_age_of_the_data(
    client: httpx.AsyncClient, store: FakeStore, registry: CollectorRegistry
) -> None:
    store.updates = {"binance": ago(7)}

    response = await client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert 'api_data_age_seconds{exchange="binance"} 7.0' in response.text
    assert sample(registry, "api_data_age_seconds", exchange="bybit") is None


async def test_metrics_stay_readable_without_the_database(
    client: httpx.AsyncClient, store: FakeStore
) -> None:
    store.down = True

    response = await client.get("/metrics")

    assert response.status_code == 200
    assert "api_requests_total" in response.text


async def test_funding_is_not_rounded(client: httpx.AsyncClient, store: FakeStore) -> None:
    store.add(symbol_state(funding_rate=Decimal("-0.000012345678")))

    assert (await client.get(STATE)).json()["funding_rate"] == "-0.000012345678"
