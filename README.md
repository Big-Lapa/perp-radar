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
```

Ingestor metrics: http://127.0.0.1:9101/metrics (Bybit) and
http://127.0.0.1:9102/metrics (Binance).

## Known limits

- Binance pushes only the largest liquidation of a symbol in each second, so its
  liquidation sums are lower than what really happened.
- Binance open interest is polled over REST every 10 seconds.
- Gaps in the data are logged and counted, not filled.

Stack: Python 3.12, asyncio, Kafka, PostgreSQL, FastAPI, SQLAlchemy, Debezium, Docker.
