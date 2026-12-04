# perp-radar

[![CI](https://github.com/Big-Lapa/perp-radar/actions/workflows/ci.yml/badge.svg)](https://github.com/Big-Lapa/perp-radar/actions/workflows/ci.yml)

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
uv run python -m perp_radar.alerts
uv run python -m perp_radar.notifier
```

Metrics: http://127.0.0.1:9101/metrics (Bybit ingestor), 9102 (Binance
ingestor), 9103 (alerts) and 9104 (notifier).

The aggregator waits out a PostgreSQL restart: it goes back to the last
committed Kafka offsets and reads again, without counting anything twice.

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

## Alerts

| Rule | Fires when | Quiet for |
|---|---|---|
| basis | z-score over 24h at least 3 and basis at least 0.1%, either sign | 1h |
| funding | rate at least 0.05% per funding interval, either sign | 8h |
| liquidations | last 5m at least 5x the 24h average and at least $1M | 30m |
| open interest | changed by 3% or more in 15m | 1h |

All numbers are settings, see [.env.example](.env.example). The quiet time is per
rule and symbol. Only minutes that closed less than 5 minutes ago are judged.

An alert and its outbox row are written in one transaction. Debezium publishes
the row to the `alerts` topic and the notifier sends it to Telegram, at least
once: a rare duplicate is possible, an alert older than an hour is not sent.
For Telegram set `TELEGRAM_BOT_TOKEN` (from @BotFather) and `TELEGRAM_CHAT_ID`
in `.env`.

PostgreSQL keeps at most 1 GB of log for Debezium. If Kafka Connect stays down
longer than that, the replication slot is lost along with the unpublished
alerts. To recreate it:

```
curl.exe -X DELETE http://127.0.0.1:8083/connectors/perp-radar-outbox
docker compose exec postgres psql -U perp_radar -c "SELECT pg_drop_replication_slot('perp_radar_outbox')"
docker compose up -d connect-init
```

The same first command followed by the last one applies a changed connector config.

## Checks

```
uv run ruff check
uv run ruff format --check
uv run mypy
uv run pytest --cov
uv run pytest -m e2e
```

Tests of the SQL and of the API over it use the compose Postgres and are skipped
without it. CI sets `REQUIRE_POSTGRES=1`, which turns that skip into a failure.
`--cov` fails below 85% coverage.

The end-to-end tests need only Docker: they start their own Kafka and PostgreSQL,
run the aggregator against them and restart the database under it. A plain
`pytest` leaves them out.

GitHub Actions runs all of this on every pull request.
[.gitlab-ci.yml](.gitlab-ci.yml) has the same Python steps except the end-to-end
tests, which there would need Docker-in-Docker on a privileged runner. Its
commands were tried locally in the same image, the file has not run on GitLab
itself.

## Known limits

- Binance pushes only the largest liquidation of a symbol in each second, so its
  liquidation sums are lower than what really happened.
- Binance open interest is polled over REST every 10 seconds.
- Gaps in the data are logged and counted, not filled.
- The funding rule compares the rate per interval, so symbols settling every 4h
  or 1h are underrated.

Stack: Python 3.12, asyncio, Kafka, PostgreSQL, FastAPI, SQLAlchemy, Debezium, Docker.
