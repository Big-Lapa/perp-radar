# perp-radar

Real-time market state for perpetual futures on Bybit and Binance.

Exchange streams go to Kafka. A consumer builds minute bars and a per-symbol
state in PostgreSQL: price, basis (mark vs index), funding, open interest and
liquidations. A REST API serves the state and a screener, and alert rules send
messages to Telegram.

Work in progress. See [docs/PLAN.md](docs/PLAN.md) for the architecture and stages.

## Running

```
docker compose up -d
uv run python -m perp_radar.ingestor bybit
uv run python -m perp_radar.ingestor binance
uv run python -m perp_radar.aggregator
uv run python -m perp_radar.api
```

Ingestor metrics: http://127.0.0.1:9101/metrics (Bybit) and
http://127.0.0.1:9102/metrics (Binance).

## API

Listens on http://127.0.0.1:8000, without authentication. Interactive docs are at
`/docs`.

| Request | Answer |
|---|---|
| `GET /symbols/{exchange}/{symbol}/state` | latest snapshot of a symbol |
| `GET /symbols/{exchange}/{symbol}/bars?tf=1m\|1h\|4h&from=&to=` | candles, at most 5000 per request |
| `GET /screener?sort=basis_z\|funding\|oi_change\|liq_1h&order=abs\|desc\|asc&limit=&exchange=` | symbols ranked by a metric |
| `GET /health` | 503 only when the database is unreachable; reports the age of the data |
| `GET /metrics` | Prometheus metrics |

Prices and sizes are strings, so nothing is rounded on the way. A candle carries
`minutes`, the number of one minute bars behind it: fewer than expected means the
interval is still running or has a hole. A snapshot older than a minute is marked
`stale` and left out of the screener unless `include_stale=true`.

How the candles query was measured and tuned: [docs/performance.md](docs/performance.md).

## Known limits

- Binance pushes only the largest liquidation of a symbol in each second, so its
  liquidation sums are lower than what really happened.
- Binance open interest is polled over REST every 10 seconds.
- Gaps in the data are logged and counted, not filled.

Stack: Python 3.12, asyncio, Kafka, PostgreSQL, FastAPI, SQLAlchemy, Debezium, Docker.
