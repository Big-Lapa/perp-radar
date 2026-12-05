# Load test

How fast does one aggregator get through a backlog, and does it lose or double
anything on the way?

## Method

1. `tools/record.py` copies a continuous stretch of `md.trades`, `md.tickers` and
   `md.liquidations` to a JSONL file. It uses no consumer group and keeps the
   order of every partition.
2. `tools/replay.py` starts an empty Kafka and PostgreSQL in containers, loads the
   whole file into topics with 6 partitions, and only then starts the aggregator
   as its own process. Nothing else is being produced while it is measured.
3. The committed offsets of the group are sampled every second until the lag is 0.
4. The result is checked: trade count, volume and liquidated USD in `bars_1m`,
   plus whatever went to `md.dlq`, must equal the sums over the file.

## Data

Live data of 2026-12-05, 02:00:00 to 02:19:25 UTC, longest pause between two
events 0.1 s:

| | |
|---|---|
| Events | 1 000 000 |
| Trades, tickers, liquidations | 971 642, 27 756, 602 |
| Symbols | BTCUSDT, ETHUSDT, SOLUSDT on Bybit and Binance |
| Rate when it arrived | about 860 events/s |
| File | 389 MB, not in the repository |

## Machine

AMD Ryzen 5 7500F (6 cores, 12 threads), 32 GB, Windows 11. Kafka 4.3.0 and
PostgreSQL 18 with default settings in Docker Desktop 29.10.1; the aggregator is
Python 3.12 running on Windows. The two live ingestors and the compose containers
kept running on the same machine.

These are numbers of a desktop with Docker's network between the process and its
servers. They are good for comparing one version of the code with another, not as
a capacity figure for a Linux host.

## Results

| Run | Seconds | Events/s overall | Events/s from the first commit on |
|---|---|---|---|
| 1 | 42.8 | 23 358 | 24 744 |
| 2 | 43.8 | 22 824 | 24 131 |
| 3 | 42.8 | 23 341 | 24 724 |

Every run ended with 125 bars, no dead letters and sums equal to the recording.
The median run is about 27 times faster than the events arrived.

"Overall" counts from the start of the process: imports, migrations and joining
the consumer group. On a new broker the first commit shows up after about 3 s.

Consumer lag in run 1:

| Seconds | 1.4 | 3.4 | 7.5 | 10.5 | 19.6 | 29.7 | 35.7 | 39.8 | 41.8 | 42.8 |
|---|---|---|---|---|---|---|---|---|---|---|
| Lag, thousands | 1000 | 975 | 836 | 752 | 492 | 273 | 136 | 44 | 16 | 0 |

The lag is what has not been committed, and an offset is not committed while a bar
that needs it is still only in memory. So the curve trails the processing a little.

## Where the time goes

One more run was sampled with [py-spy](https://github.com/benfred/py-spy), 200
times a second: 43.9 s, 5408 samples, so Python was busy for about 27 s of it.
The rest it was waiting or not yet started; this profile does not say on what.

| Part | Share of the samples |
|---|---|
| `Aggregator.add`: putting an event into its bar | 55% |
| of that `bars.apply` | 34% |
| of that `dataclasses.replace`, a new `Bar` for every event | 22% |
| of that `minute_of` | 8% |
| of that the check for late events | 5% |
| `decode`: parsing and validating the record with Pydantic | 17% |
| reading from Kafka (`getmany`) | 7% |
| recalculating statistics and writing bars | 3% |
| outside the processing step: startup, event loop, Kafka client tasks | 12% |
| the rest of the step | 6% |

SQLAlchemy and asyncpg together appear in 8% of the samples: on this load the
database is not what keeps the processor busy.

## What could be made faster

Not done here, so that these numbers describe the code as it is:

- A bar is immutable and copied for every trade. Collecting a batch of trades per
  bar and building one new object would remove most of those copies.
- The minute of an event is calculated more than once on its way into a bar.
- Parsing is the next largest cost. It could be made cheaper only by validating
  less, which needs a reason beyond speed.

A single process was measured. The topics have 6 partitions, so up to 6
aggregators could share the work, but how much faster that is was not measured.

## Repeating it

With the stack from `docker compose up -d` and the ingestors collecting data for a
while (the topics keep three days):

```
uv run python -m tools.record --since 2026-01-15T12:00:00+00:00
uv run python -m tools.replay data/recordings/<file>.jsonl
```

`record` prints the time span and the longest pause, which shows whether an
ingestor was down inside the window. `--events` changes the size.

For a profile, while `replay` is running, find the interpreter of the aggregator
and attach to it (PowerShell):

```
$aggregator = Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
    Where-Object { $_.CommandLine -match 'perp_radar\.aggregator' -and $_.ExecutablePath -notmatch '\.venv' } |
    Select-Object -First 1
uvx py-spy record --pid $aggregator.ProcessId --rate 200 --output profile.svg
```

Stop a locally running aggregator first, so that the right process is picked.
