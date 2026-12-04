from collections.abc import Mapping, Sequence
from dataclasses import fields
from datetime import datetime

from sqlalchemy import delete, func, insert, select
from sqlalchemy.ext.asyncio import create_async_engine

from perp_radar import kafka
from perp_radar.alerts.rules import Minute
from perp_radar.alerts.runner import SymbolStats
from perp_radar.db import CONNECT_ARGS, alerts, bars, database_errors, outbox, symbol_state
from perp_radar.events import Alert

_MINUTE_COLUMNS = [bars.c[f.name] for f in fields(Minute)]


class Alerts:
    def __init__(self, url: str) -> None:
        self._engine = create_async_engine(url, pool_pre_ping=True, connect_args=CONNECT_ARGS)

    async def close(self) -> None:
        await self._engine.dispose()

    async def stats(self) -> list[SymbolStats]:
        query = (
            select(
                symbol_state.c.exchange,
                symbol_state.c.symbol,
                symbol_state.c.stats_at,
                symbol_state.c.basis_z,
            )
            .where(symbol_state.c.stats_at.is_not(None))
            .order_by(symbol_state.c.exchange, symbol_state.c.symbol)
        )
        async with database_errors(), self._engine.connect() as connection:
            rows = (await connection.execute(query)).mappings().all()
        return [SymbolStats(**row) for row in rows]

    async def history(
        self, exchange: str, symbol: str, since: datetime, until: datetime
    ) -> list[Minute]:
        query = (
            select(*_MINUTE_COLUMNS)
            .where(
                bars.c.exchange == exchange,
                bars.c.symbol == symbol,
                bars.c.ts > since,
                bars.c.ts <= until,
            )
            .order_by(bars.c.ts)
        )
        async with database_errors(), self._engine.connect() as connection:
            rows = (await connection.execute(query)).mappings().all()
        return [Minute(**row) for row in rows]

    async def last_fired(self, exchange: str, symbol: str) -> Mapping[str, datetime]:
        query = (
            select(alerts.c.rule, func.max(alerts.c.ts))
            .where(alerts.c.exchange == exchange, alerts.c.symbol == symbol)
            .group_by(alerts.c.rule)
        )
        async with database_errors(), self._engine.connect() as connection:
            rows = (await connection.execute(query)).all()
        return {rule: ts for rule, ts in rows}

    async def save(self, items: Sequence[Alert]) -> None:
        """Stores alerts and queues them for publishing, both or neither."""
        if not items:
            return
        payloads = [item.model_dump(mode="json") for item in items]
        stored = [
            {
                "id": item.id,
                "rule": item.rule,
                "exchange": item.exchange,
                "symbol": item.symbol,
                "ts": item.ts,
                "readings": payload["values"],
            }
            for item, payload in zip(items, payloads, strict=True)
        ]
        queued = [
            {
                "id": item.id,
                "aggregatetype": kafka.ALERTS,
                "aggregateid": item.key,
                "type": item.rule,
                "payload": payload,
            }
            for item, payload in zip(items, payloads, strict=True)
        ]
        async with database_errors(), self._engine.begin() as connection:
            await connection.execute(insert(alerts), stored)
            await connection.execute(insert(outbox), queued)
            await connection.execute(delete(outbox).where(outbox.c.id.in_([i.id for i in items])))
