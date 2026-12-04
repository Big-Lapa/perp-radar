# perp-radar: implementation plan

## Goal

A service that watches perpetual futures on Bybit and Binance in real time and
keeps an up-to-date market state per symbol: price bars, basis (mark vs index),
funding, open interest, liquidations. It exposes the state over a REST API and
sends alerts to Telegram when something unusual happens.

It is useful for real trading (basis fade on 4H, coin screening) and it shows
production backend skills: event streams, state built from events, PostgreSQL
design and tuning, reliable integrations with external APIs, tests, CI.

## Architecture

```mermaid
flowchart LR
    BY[Bybit WS + REST] --> ING[ingestor]
    BN[Binance WS + REST] --> ING
    ING -->|md.trades / md.tickers / md.liquidations| K[(Kafka)]
    K --> AGG[aggregator]
    AGG -->|bars, symbol state| PG[(PostgreSQL)]
    AGG -->|bad events| DLQ[md.dlq]
    PG --> API[api - FastAPI]
    PG --> AL[alerts]
    AL -->|outbox table| PG
    PG -->|Debezium CDC| K2[(alerts topic)]
    K2 --> TG[telegram notifier]
```

One Python package, several entry points:
`python -m perp_radar.ingestor`, `.aggregator`, `.api`, `.alerts`, `.notifier`.

## Events

All exchange messages are normalized into one schema (Pydantic models in
`perp_radar/events.py`). Every event has `exchange`, `symbol`, `event_time`
(exchange time), `received_at` (our time) and a stable `event_id` for dedup.

| Event | Fields | Source |
|---|---|---|
| `Trade` | price, qty, side (taker), trade_id | Bybit `publicTrade`, Binance `aggTrade` |
| `Ticker` | mark_price, index_price, last_price, funding_rate, next_funding_time, open_interest | Bybit `tickers`, Binance `markPrice@1s` (+ OI from REST) |
| `Liquidation` | side, price, qty | Bybit `allLiquidation`, Binance `forceOrder` |

Check the current exchange docs at the start of stages 1 and 3. Stream names change.

Kafka topics (single KRaft broker in compose):
- `md.trades`, `md.tickers`, `md.liquidations`: key = `exchange:symbol`, so
  events of one symbol stay ordered in one partition.
- `md.dlq`: events that failed validation or processing, with the error.
- `alerts`: produced by Debezium from the outbox table.

## Data model (PostgreSQL)

`bars_1m`: one row per exchange, symbol and minute.
- open, high, low, close, volume, buy_volume, sell_volume, trade_count
- liq_long_usd, liq_short_usd
- mark_close, index_close, basis (= (mark - index) / index), funding_rate, open_interest
- PK `(exchange, symbol, ts)`; range-partitioned by `ts` per day.
  Partitions are created ahead by the aggregator; old ones are dropped by retention.

`symbol_state`: latest snapshot per exchange and symbol (price, basis, basis z-score,
funding, OI change 1h, liquidations 1h, updated_at). This is the read model for the
screener.

`alerts`: fired alerts with rule, symbol, values, created_at.

`outbox`: rows for Debezium (outbox event router). Written in the same transaction
as the alert, so an alert is published only if it was saved.

Higher timeframes (1h, 4h) are aggregated from `bars_1m` in SQL. If that gets slow,
add a rollup table. Measure first and record EXPLAIN ANALYZE before and after in
`docs/performance.md`.

## Aggregation and delivery guarantees

- The aggregator keeps the open minute of each symbol in memory.
- When a minute closes, the full bar is upserted (overwrite, not increment), and
  only then are Kafka offsets committed.
- After a crash, uncommitted events (the open minute) are replayed and the bar is
  rebuilt from scratch. Overwrite makes the replay safe, so there is no
  double counting.
- Late events for an already flushed minute: re-read the bar, merge, upsert again
  (within a grace window); older ones go to the DLQ as `late`.
- Invalid payloads go to the DLQ. They never block the partition.

## Integration reliability (ingestor)

- Reconnect with exponential backoff and jitter; resubscribe after reconnect.
- Ping/heartbeat; treat silence longer than N seconds as a dead connection.
- Detect gaps (trade id jumps, reconnect windows). Log them and expose a metric.
- Periodic REST reconciliation: compare open interest and last price from REST with
  the stream state. Log the drift.
- Respect REST rate limits (a small token bucket).

## API

- `GET /symbols/{exchange}/{symbol}/state`
- `GET /symbols/{exchange}/{symbol}/bars?tf=1m|1h|4h&from=&to=`
- `GET /screener?sort=basis_z|funding|oi_change|liq_1h&limit=`
- `GET /health`, `GET /metrics` (Prometheus)

## Alert rules (first version)

- basis z-score above a threshold (rolling 24h of 1m basis)
- funding rate extreme (absolute or annualized)
- liquidation spike: 5m liquidations vs rolling average
- open interest jump: change over 15m above a threshold

Every rule has a cooldown per symbol. Thresholds live in config.

## Stages

Each stage: plan in chat → Andrei's ok → unit tests → Andrei's review → code →
demo → commits.

1. **Skeleton and Bybit ingestor**
   uv project, ruff, mypy, settings, logging; docker-compose with Kafka (KRaft) and
   Postgres; event models; Bybit WS client for a configured symbol list → Kafka.
   *Done when:* live normalized events are visible in the topics (a small console
   consumer script).

2. **Aggregator**
   Alembic migrations (partitioned `bars_1m`, `symbol_state`), minute bars,
   overwrite upsert, offset commit after flush, DLQ, partition management.
   *Done when:* bars grow in Postgres; killing the aggregator mid-minute and
   restarting gives the same bars.

3. **Binance ingestor and reliability**
   Binance streams, reconnect/backoff, heartbeat, gap detection, REST
   reconciliation, rate limiting.
   *Done when:* both exchanges flow; pulling the network for 30s recovers on
   its own and the gap is logged.

4. **API and screener**
   FastAPI endpoints, higher timeframe queries, indexes, `docs/performance.md`
   with EXPLAIN before and after.
   *Done when:* endpoints return real data; the 4h bars query for 30 days is
   measured and tuned.

5. **Alerts**
   Rules, cooldowns, alerts + outbox in one transaction, Debezium (Kafka Connect)
   in compose with the outbox event router, Telegram notifier.
   *Done when:* a forced rule fires and the message arrives in Telegram.

6. **Tests, load test, CI, docs**
   - unit: fill the gaps left by the per-stage tests
   - functional: API against a test database
   - e2e: Testcontainers (Kafka + Postgres): events in → bars and state out
   - load: record a live stream to JSONL, replay it at max speed, measure
     events/sec and consumer lag; write the numbers in the README
   - GitHub Actions: ruff, mypy, pytest (plus `.gitlab-ci.yml` with the same steps)
   - README: what it is, diagram, quick start, design decisions, numbers
   *Done when:* CI is green and the README is ready to show.

Later (not in the first version): ClickHouse sink for raw trades; account risk
module (prop-firm rules on private account events).

## Repository layout

```
perp-radar/
  src/perp_radar/
    config.py  logging.py  events.py
    kafka.py   db.py
    ingestor/   (bybit.py, binance.py, __main__.py)
    aggregator/ (bars.py, consumer.py, __main__.py)
    api/        (app.py, queries.py, __main__.py)
    alerts/     (rules.py, runner.py, __main__.py)
    notifier/   (telegram.py, __main__.py)
  migrations/          Alembic
  deploy/debezium/     connector config
  tools/               record.py, replay.py, console_consumer.py
  tests/
  docker-compose.yml
  pyproject.toml
  .env.example
```
