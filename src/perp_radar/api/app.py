"""HTTP routes. Everything they know about the database comes through Store."""

import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, get_args

import structlog
from fastapi import FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from pydantic import BaseModel, Field

from perp_radar.api.queries import Candle, Order, ScreenerSort, Store, StoreUnavailable, SymbolState
from perp_radar.api.timeframes import RangeError, Timeframe, resolve_range
from perp_radar.events import Exchange

log = structlog.get_logger()

_UNMATCHED = "unmatched"


@dataclass(frozen=True)
class StateView(SymbolState):
    stale: bool


class BarsResponse(BaseModel):
    exchange: str
    symbol: str
    tf: Timeframe
    start: datetime = Field(serialization_alias="from")
    end: datetime = Field(serialization_alias="to")
    bars: list[Candle]


class ScreenerResponse(BaseModel):
    items: list[StateView]


class HealthResponse(BaseModel):
    status: Literal["ok", "unavailable"]
    data_age_seconds: dict[str, float | None]


SymbolName = Annotated[str, Path(min_length=1, max_length=40)]


def _now() -> datetime:
    return datetime.now(UTC)


def create_app(
    store: Store,
    *,
    stale_after: timedelta = timedelta(seconds=60),
    clock: Callable[[], datetime] = _now,
    registry: CollectorRegistry | None = None,
) -> FastAPI:
    app = FastAPI(title="perp-radar")
    registry = registry or CollectorRegistry()
    requests = Counter(
        "api_requests", "Requests served", ["method", "route", "status"], registry=registry
    )
    durations = Histogram("api_request_seconds", "Time to answer", ["route"], registry=registry)
    data_age = Gauge(
        "api_data_age_seconds",
        "Age of the newest symbol state",
        ["exchange"],
        registry=registry,
    )

    def view(state: SymbolState, now: datetime) -> StateView:
        stale = state.updated_at is None or now - state.updated_at > stale_after
        return StateView(**asdict(state), stale=stale)

    async def known_state(exchange: str, symbol: str) -> SymbolState:
        state = await store.state(exchange, symbol)
        if state is None:
            raise HTTPException(404, f"no data for {exchange} {symbol}")
        return state

    async def ages() -> dict[str, float]:
        updates = await store.latest_updates()
        now = clock()
        return {exchange: (now - updated).total_seconds() for exchange, updated in updates.items()}

    @app.middleware("http")
    async def measure(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        started = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            # the template, not the path: one label per symbol would never stop growing
            route = getattr(request.scope.get("route"), "path", _UNMATCHED)
            requests.labels(request.method, route, str(status)).inc()
            durations.labels(route).observe(time.perf_counter() - started)

    @app.exception_handler(StoreUnavailable)
    async def unavailable(request: Request, error: StoreUnavailable) -> JSONResponse:
        log.error("database request failed", path=request.url.path, error=str(error))
        return JSONResponse({"detail": "database is unavailable"}, status_code=503)

    @app.get("/symbols/{exchange}/{symbol}/state")
    async def state(exchange: Exchange, symbol: SymbolName) -> StateView:
        found = await known_state(exchange, symbol.upper())
        return view(found, clock())

    @app.get("/symbols/{exchange}/{symbol}/bars")
    async def bars(
        exchange: Exchange,
        symbol: SymbolName,
        tf: Timeframe,
        start: Annotated[datetime | None, Query(alias="from")] = None,
        end: Annotated[datetime | None, Query(alias="to")] = None,
    ) -> BarsResponse:
        try:
            lower, upper = resolve_range(tf, start, end, clock())
        except RangeError as error:
            raise HTTPException(422, str(error)) from error
        symbol = symbol.upper()
        await known_state(exchange, symbol)
        found: Sequence[Candle] = await store.candles(exchange, symbol, tf, lower, upper)
        return BarsResponse(
            exchange=exchange, symbol=symbol, tf=tf, start=lower, end=upper, bars=list(found)
        )

    @app.get("/screener")
    async def screener(
        sort: ScreenerSort = ScreenerSort.BASIS_Z,
        order: Order = Order.ABS,
        limit: Annotated[int, Query(ge=1, le=200)] = 20,
        exchange: Exchange | None = None,
        include_stale: bool = False,
    ) -> ScreenerResponse:
        now = clock()
        fresh_after = None if include_stale else now - stale_after
        found = await store.screener(sort, order, limit, exchange, fresh_after)
        return ScreenerResponse(items=[view(state, now) for state in found])

    @app.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse | JSONResponse:
        # only the database decides: restarting the api would not revive an ingestor
        try:
            found = await ages()
        except StoreUnavailable as error:
            log.error("health check failed", error=str(error))
            return JSONResponse({"status": "unavailable"}, status_code=503)
        return HealthResponse(
            status="ok",
            data_age_seconds={exchange: found.get(exchange) for exchange in get_args(Exchange)},
        )

    @app.get("/metrics")
    async def metrics() -> Response:
        data_age.clear()
        try:
            for exchange, age in (await ages()).items():
                data_age.labels(exchange).set(age)
        except StoreUnavailable as error:
            log.warning("data age is unknown", error=str(error))
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    return app
