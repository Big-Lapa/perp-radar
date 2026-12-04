from collections.abc import Callable
from decimal import Decimal
from typing import Any

import httpx
import pytest
from structlog.testing import capture_logs

from perp_radar.ingestor.rest import (
    BinanceRest,
    BybitRest,
    Drift,
    OpenInterestPoller,
    Reconciler,
    RestClient,
    RestError,
    TokenBucket,
)
from tests.market import Clock, ticker


class FakeTime:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def bucket(time: FakeTime, per_minute: int = 60) -> TokenBucket:
    return TokenBucket(per_minute, clock=time, sleep=time.sleep)


Handler = Callable[[httpx.Request], httpx.Response]


def client(handler: Handler, time: FakeTime | None = None) -> RestClient:
    time = time or FakeTime()
    http = httpx.AsyncClient(
        base_url="https://exchange.test", transport=httpx.MockTransport(handler)
    )
    return RestClient(http, bucket(time, 6000), sleep=time.sleep)


async def test_requests_within_the_budget_do_not_wait() -> None:
    time = FakeTime()
    limiter = bucket(time)

    for _ in range(60):
        await limiter.acquire(1)

    assert time.slept == []


async def test_spent_budget_waits_for_the_refill() -> None:
    time = FakeTime()
    limiter = bucket(time)
    await limiter.acquire(60)

    await limiter.acquire(5)

    # one token a second
    assert time.now == pytest.approx(5)


async def test_refill_never_exceeds_the_capacity() -> None:
    time = FakeTime()
    limiter = bucket(time)
    time.now = 3600
    await limiter.acquire(60)

    await limiter.acquire(1)

    assert time.now == pytest.approx(3601)


async def test_weight_above_the_capacity_is_refused() -> None:
    with pytest.raises(ValueError):
        await bucket(FakeTime()).acquire(61)


async def test_json_is_returned() -> None:
    rest = client(lambda request: httpx.Response(200, json={"ok": request.url.params["a"]}))

    assert await rest.get_json("/x", {"a": "1"}, weight=1) == {"ok": "1"}


@pytest.mark.parametrize("status", [429, 418])
async def test_rate_limit_answer_waits_as_asked_and_retries(status: int) -> None:
    time = FakeTime()
    answers = [httpx.Response(status, headers={"Retry-After": "7"}), httpx.Response(200, json=1)]

    result = await client(lambda _: answers.pop(0), time).get_json("/x", {}, weight=1)

    assert result == 1
    assert 7 in time.slept


async def test_rate_limit_without_a_hint_waits_a_minute() -> None:
    time = FakeTime()
    answers = [httpx.Response(429), httpx.Response(200, json=1)]

    await client(lambda _: answers.pop(0), time).get_json("/x", {}, weight=1)

    assert 60 in time.slept


async def test_persistent_rate_limit_gives_up() -> None:
    rest = client(lambda _: httpx.Response(429, headers={"Retry-After": "1"}))

    with pytest.raises(RestError):
        await rest.get_json("/x", {}, weight=1)


def timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectTimeout("no route", request=request)


@pytest.mark.parametrize(
    "handler",
    [
        lambda _: httpx.Response(500),
        lambda _: httpx.Response(200, text="<html>"),
        timeout,
    ],
)
async def test_failed_request_raises_one_kind_of_error(handler: Handler) -> None:
    with pytest.raises(RestError):
        await client(handler).get_json("/x", {}, weight=1)


async def test_binance_answers_are_read() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["symbol"] == "BTCUSDT"
        if request.url.path == "/fapi/v1/openInterest":
            return httpx.Response(200, json={"openInterest": "120146.196"})
        assert request.url.path == "/fapi/v1/ticker/price"
        return httpx.Response(200, json={"price": "51814.90"})

    rest = BinanceRest(client(handler))

    assert await rest.open_interest("BTCUSDT") == Decimal("120146.196")
    assert await rest.last_price("BTCUSDT") == Decimal("51814.90")


async def test_bybit_answers_are_read() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v5/market/tickers"
        assert request.url.params["category"] == "linear"
        entry = {"lastPrice": "51688.80", "openInterest": "75531.837"}
        return httpx.Response(200, json={"retCode": 0, "result": {"list": [entry]}})

    rest = BybitRest(client(handler))

    assert await rest.open_interest("BTCUSDT") == Decimal("75531.837")
    assert await rest.last_price("BTCUSDT") == Decimal("51688.80")


@pytest.mark.parametrize(
    "body",
    [
        {"retCode": 10001, "retMsg": "params error: symbol invalid", "result": {}},
        {"retCode": 0, "result": {"list": []}},
    ],
)
async def test_bybit_error_answer_with_status_200_raises(body: dict[str, Any]) -> None:
    rest = BybitRest(client(lambda _: httpx.Response(200, json=body)))

    with pytest.raises(RestError):
        await rest.last_price("BTCUSDT")


class FakeRest:
    def __init__(self) -> None:
        self.interest = {"BTCUSDT": Decimal("5000"), "ETHUSDT": Decimal("70")}
        self.price = {"BTCUSDT": Decimal("100.5"), "ETHUSDT": Decimal("100.5")}
        self.failing: set[str] = set()

    async def open_interest(self, symbol: str) -> Decimal:
        if symbol in self.failing:
            raise RestError("down")
        return self.interest[symbol]

    async def last_price(self, symbol: str) -> Decimal:
        if symbol in self.failing:
            raise RestError("down")
        return self.price[symbol]


def poller(rest: FakeRest, clock: Clock, got: dict[str, Decimal]) -> OpenInterestPoller:
    return OpenInterestPoller(rest, ["BTCUSDT", "ETHUSDT"], got.__setitem__, clock=clock)


async def test_poll_passes_open_interest_on() -> None:
    got: dict[str, Decimal] = {}

    await poller(FakeRest(), Clock(0), got).poll()

    assert got == {"BTCUSDT": 5000, "ETHUSDT": 70}


async def test_one_failing_symbol_does_not_stop_the_others() -> None:
    rest, got = FakeRest(), {}
    rest.failing.add("BTCUSDT")

    with capture_logs() as logs:
        await poller(rest, Clock(0), got).poll()

    assert got == {"ETHUSDT": 70}
    assert any(e["log_level"] == "warning" for e in logs)


@pytest.mark.parametrize(("now", "stale"), [(60, []), (61, ["BTCUSDT"])])
async def test_open_interest_becomes_stale_when_polls_keep_failing(
    now: float, stale: list[str]
) -> None:
    rest, clock = FakeRest(), Clock(0)
    polling = poller(rest, clock, {})
    await polling.poll()
    rest.failing.add("BTCUSDT")
    clock.set(now)
    await polling.poll()

    assert polling.stale() == stale


def reconciler(rest: FakeRest, *, open_interest: bool = True) -> Reconciler:
    return Reconciler(
        rest, ["BTCUSDT", "ETHUSDT"], compare_open_interest=open_interest, threshold=0.005
    )


async def test_symbols_without_stream_data_are_skipped() -> None:
    assert await reconciler(FakeRest()).run_once() == []


async def test_drift_is_relative_to_the_rest_value() -> None:
    rest = FakeRest()
    rest.price["BTCUSDT"] = Decimal("200")
    check = reconciler(rest)
    check.observe(ticker(1, last="190", open_interest="5500"))

    drifts = await check.run_once()

    assert drifts == [
        Drift("BTCUSDT", "last_price", Decimal("190"), Decimal("200"), pytest.approx(0.05)),
        Drift("BTCUSDT", "open_interest", Decimal("5500"), Decimal("5000"), pytest.approx(0.1)),
    ]


async def test_latest_ticker_is_compared() -> None:
    check = reconciler(FakeRest())
    check.observe(ticker(1, last="1"))
    check.observe(ticker(2, last="100.5"))

    assert (await check.run_once())[0].relative == 0


async def test_open_interest_is_not_compared_with_its_own_source() -> None:
    check = reconciler(FakeRest(), open_interest=False)
    check.observe(ticker(1))

    assert [d.field for d in await check.run_once()] == ["last_price"]


@pytest.mark.parametrize(("last", "warned"), [("100.9", False), ("102", True)])
async def test_only_a_large_price_drift_is_a_warning(last: str, warned: bool) -> None:
    check = reconciler(FakeRest())
    check.observe(ticker(1, last=last))

    with capture_logs() as logs:
        await check.run_once()

    assert any(e["log_level"] == "warning" for e in logs) is warned


async def test_failing_rest_does_not_stop_reconciliation() -> None:
    rest = FakeRest()
    rest.failing.add("BTCUSDT")
    check = reconciler(rest, open_interest=False)
    check.observe(ticker(1))
    check.observe(ticker(1, symbol="ETHUSDT"))

    assert [d.symbol for d in await check.run_once()] == ["ETHUSDT"]
