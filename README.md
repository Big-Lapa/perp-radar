# perp-radar

Real-time market state for perpetual futures on Bybit and Binance.

Exchange streams go to Kafka. A consumer builds minute bars and a per-symbol
state in PostgreSQL: price, basis (mark vs index), funding, open interest and
liquidations. A REST API serves the state and a screener, and alert rules send
messages to Telegram.

Work in progress. See [docs/PLAN.md](docs/PLAN.md) for the architecture and stages.

Stack: Python 3.12, asyncio, Kafka, PostgreSQL, FastAPI, SQLAlchemy, Debezium, Docker.
