# perp-radar

[![CI](https://github.com/Big-Lapa/perp-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/Big-Lapa/perp-radar/actions/workflows/ci.yml)

Real-time market state for perpetual futures on Bybit and Binance: minute bars,
basis (mark vs index), funding, open interest and liquidations per symbol, served
over a REST API, with alerts to Telegram.

```mermaid
flowchart LR
    BY[Bybit WS + REST] --> ING[ingestors]
    BN[Binance WS + REST] --> ING
    ING -->|trades, tickers, liquidations| K[(Kafka)]
    K --> AGG[aggregator]
    AGG -->|bars, symbol state| PG[(PostgreSQL)]
    AGG -->|bad and late events| DLQ[md.dlq]
    PG --> API[REST API]
    PG --> AL[alerts]
    AL -->|alert + outbox row| PG
    PG -->|Debezium| T[(alerts topic)]
    T --> TG[Telegram notifier]
```

## Quick start

Needs Docker and [uv](https://docs.astral.sh/uv/). The defaults work without a
`.env`; [.env.example](.env.example) lists every setting.

```
docker compose up -d
uv run python -m perp_radar.ingestor bybit
uv run python -m perp_radar.ingestor binance
uv run python -m perp_radar.aggregator
uv run python -m perp_radar.api
uv run python -m perp_radar.alerts
uv run python -m perp_radar.notifier
```

Each service runs in its own terminal. The API is on http://127.0.0.1:8000/docs.
The notifier needs a Telegram bot and does not start without one, see
[docs/operations.md](docs/operations.md#alerts).

## Design decisions

- **Bars are overwritten, never incremented.** The aggregator keeps the open
  minute in memory, writes the whole bar and only then commits Kafka offsets.
  Every bar remembers the last offset it counted from each stream, so reading a
  topic again after a crash changes nothing.
- **A database outage is waited out.** On an error the aggregator drops what is
  in memory, rewinds to the committed offsets and reads again. There is no second
  buffer that could disagree with Kafka.
- **A bad event never blocks a partition.** Records that cannot be parsed, and
  events more than an hour behind their stream, go to `md.dlq` with the reason.
- **Alerts go through a transactional outbox.** The alert and the message to
  publish are written in one transaction and Debezium reads the second from the
  database log, so nothing is sent that was not saved, and a restart of any
  service in between loses nothing.
- **PostgreSQL before another database.** Minute bars are partitioned by day, and
  a covering primary key answers the candles query from the index. Measured
  before changing: [docs/performance.md](docs/performance.md).
- **Rules and aggregation are pure code.** Parsing, bars and alert rules do no
  I/O, so most tests need neither Kafka nor a database.

## Numbers

| What | Result |
|---|---|
| Aggregating a recorded backlog of 1 million events | 42.8 s, 23 000 events/s |
| The same events as they arrived live | 19 min, about 860 events/s |
| Events lost or counted twice in that run | none |
| 2, 3 and 6 aggregators instead of one, same backlog | x1.5, x1.7, x1.9; six uneven symbols allow x1.7, x1.85, x2.4 |
| The whole stack in containers on a server of 2, 4 and 8 vCPU | 51 000, 78 000 and 84 000 events/s; 2 vCPU is already 59 times the live rate |
| 4h candles over 30 days, 4.3 million bars in the table | 668 ms before tuning, 56 ms after |
| Tests | 589 unit and functional, 10 end-to-end, about 90% line coverage |

Measured on a desktop (Ryzen 5 7500F, Docker Desktop on Windows). The first three
rows are one aggregator next to the running stack; the comparison of several was made
with everything else closed, where one process alone does 42 000 events/s.
Method, profile and how to repeat it: [docs/load-test.md](docs/load-test.md).

## Known limits

- Binance pushes only the largest liquidation of a symbol in each second, so its
  liquidation sums are lower than what really happened.
- Binance open interest is polled over REST every 10 seconds.
- Gaps in the data are logged and counted, not filled.
- The funding rule compares the rate per interval, so symbols settling every 4h
  or 1h are underrated.
- Delivery to Telegram is at least once: a rare duplicate is possible.
- The API has no authentication and listens on localhost only.
- One Kafka broker and one PostgreSQL instance: this is a local setup, not a
  highly available one.

## More

- [docs/operations.md](docs/operations.md): API, alert rules, metrics, recovery
  and checks
- [docs/load-test.md](docs/load-test.md): throughput of the aggregator
- [docs/performance.md](docs/performance.md): query tuning
- [docs/PLAN.md](docs/PLAN.md): architecture, data model and stages

Stack: Python 3.12, asyncio, Kafka, PostgreSQL, FastAPI, SQLAlchemy, Debezium, Docker.
