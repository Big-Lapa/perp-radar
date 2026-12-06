# Load test

How fast do the aggregators get through a backlog, what does a second or a sixth
process add, and is anything lost or doubled on the way?

## Method

1. `tools/record.py` copies a continuous stretch of `md.trades`, `md.tickers` and
   `md.liquidations` to a JSONL file. It uses no consumer group and keeps the
   order of every partition.
2. `tools/replay.py` starts an empty Kafka and PostgreSQL in containers, loads the
   whole file into topics with 6 partitions, creates the tables, and only then
   starts the aggregators, each as its own process. The broker waits 10 s before
   it shares out the partitions, so all of them begin together. A run where one
   joined late or got nothing is reported as failed.
   With `--server` all of it runs in containers with limits, see below.
3. The committed offsets of the group are sampled until the lag is 0.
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

## One aggregator

These runs and the profile below came before `replay` could start several
processes: the aggregator created the tables itself, joined the group at once and
the lag was sampled every second.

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

## Several aggregators

The same recording with 1, 2, 3 and 6 processes, seven runs of each, taking turns
so that a busy moment of the machine does not land on one of them. Unlike above,
the ingestors, the compose containers and the browser were closed.

Events/s from the first commit on:

| Aggregators | Median | Slowest | Fastest | Speedup | Best the keys allow |
|---|---|---|---|---|---|
| 1 | 42 282 | 38 169 | 43 579 | x1.00 | x1.00 |
| 2 | 64 390 | 52 802 | 68 906 | x1.52 | x1.70 |
| 3 | 71 795 | 55 782 | 75 028 | x1.70 | x1.85 |
| 6 | 78 852 | 74 265 | 86 523 | x1.86 | x2.43 |

All 28 runs ended with 125 bars, no dead letters and sums equal to the recording.

Counted from the start of the processes, the 10 s wait included, the medians are
28 231, 36 571, 38 835 and 39 628 events/s.

### Why six processes are not six times faster

Events are spread by symbol, there are only six of them, and they are far from
equally busy:

| Partition | Share of the events | Symbols |
|---|---|---|
| 0 | 39.0% | Binance SOL, Bybit BTC |
| 1 | 15.2% | Binance ETH |
| 2 | 4.7% | Bybit SOL |
| 3, 4 | none | |
| 5 | 41.1% | Binance BTC, Bybit ETH |

A process gets the same partition numbers of all three topics, and the backlog is
not gone before the busiest one is through. With six processes two have nothing
but empty partitions and one still has 41.1% of the work, which gives the last
column. More symbols would spread better; a symbol itself cannot be split,
because one process has to see all of a bar.

The measurement stays below that limit, furthest with six processes. Kafka,
PostgreSQL and the aggregators share six cores here, but the runs with several
processes were not profiled, so how much each of these costs is not known.

### How steady these numbers are

Six of the seven runs of one process lie between 42 000 and 43 600, the seventh
is 10% lower, and two and three processes vary more. An earlier series with a
browser open gave one process anything from 27 000 to 42 000 and was thrown away.
The speed of a single thread also depends on the core Windows puts it on. Read
the speedups as good to about one decimal.

The single process is much faster here than in the runs above (42 000 against
24 000 events/s). The ingestors, the containers and the browser were no longer
competing with it, but which of them mattered was not measured.

## On a small server

The runs above use the whole desktop. To see what a server of a given size does,
`replay --server N` puts everything in containers on a private Docker network and
holds each to its share of N vCPU (a vCPU here is a thread of the processor, as in
most clouds). Kafka gets a quarter, PostgreSQL a quarter, and the other half goes
to aggregators of one CPU each. Memory is the same on every size, so that it never
decides the result: Kafka 1.5 GB with a 1 GB heap, PostgreSQL 1 GB, 512 MB per
aggregator. The aggregator image is built from the `Dockerfile` in the repository.

Seven runs of each size, taking turns, with the ingestors, the other compose
containers and the browser closed. Events/s from the first commit on:

| Server | Aggregators | Median | Slowest | Fastest | Speedup | Best the keys allow |
|---|---|---|---|---|---|---|
| 2 vCPU | 1 | 51 088 | 50 672 | 52 494 | x1.00 | x1.00 |
| 4 vCPU | 2 | 77 851 | 73 393 | 85 248 | x1.52 | x1.70 |
| 8 vCPU | 4 | 83 652 | 72 384 | 88 373 | x1.64 | x1.85 |

All 21 runs ended with 125 bars, no dead letters and sums equal to the recording.
Counted from the start of the containers, the 10 s wait included, the medians are
31 778, 40 429 and 41 105 events/s.

Share of its own limit that each kind of container used between the first commit
and the end, median of the runs (the aggregators averaged):

| Server | Kafka | PostgreSQL | Aggregator |
|---|---|---|---|
| 2 vCPU | 15% of 0.5 | 9% of 0.5 | 85% of 1 |
| 4 vCPU | 10% of 1 | 6% of 1 | 66% of 1 |
| 8 vCPU | 6% of 2 | 3% of 2 | 36% of 1 |

What it says:

- The smallest server already takes the recording at about 59 times the rate it
  arrived at, and the one aggregator is what is busy there. Kafka and PostgreSQL
  use about a tenth of a CPU or less each.
- A bigger server buys less than its size suggests. The aggregators are not the
  limit any more: the symbols cannot be split, and one process still has the
  busiest partitions. At 8 vCPU two of the four aggregators have little to do,
  which is why their average is 36%. The ceiling of x1.85 is the same as with
  three processes on the desktop.
- The measured speedup is 89% of that ceiling on both bigger sizes.

Things to keep in mind. The limit is a quota of CPU time, not a reservation of
cores, so the rest of the desktop still competes for the processor and for the
Docker virtual machine. Docker Desktop puts a network layer between the host and
the containers; it carries only loading the file and sampling the lag, the
aggregators talk to Kafka and PostgreSQL over the private network. One aggregator
in a container (51 000 events/s) is faster than the same process on Windows
(42 000 events/s above). The two were not compared apart from that, so the
difference is not explained. The 4 and 8 vCPU runs vary more than the 2 vCPU runs,
which hardly vary at all.

## Repeating it

With the stack from `docker compose up -d` and the ingestors collecting data for a
while (the topics keep three days):

```
uv run python -m tools.record --since 2026-01-15T12:00:00+00:00
uv run python -m tools.replay data/recordings/<file>.jsonl --aggregators 3
uv run python -m tools.replay data/recordings/<file>.jsonl --server 4
```

The second one builds the image first, which takes a minute the first time.

`record` prints the time span and the longest pause, which shows whether an
ingestor was down inside the window. `--events` changes the size.

For a profile, while `replay` is running with one aggregator, find the
interpreter of that process and attach to it (PowerShell):

```
$aggregator = Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
    Where-Object { $_.CommandLine -match 'perp_radar\.aggregator' -and $_.ExecutablePath -notmatch '\.venv' } |
    Select-Object -First 1
uvx py-spy record --pid $aggregator.ProcessId --rate 200 --output profile.svg
```

Stop a locally running aggregator first, so that the right process is picked.
