"""What the load test records, measures and checks. No I/O here."""

import heapq
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from operator import attrgetter
from typing import NamedTuple

from perp_radar import kafka
from perp_radar.events import DeadLetter, Liquidation, Trade


class Recorded(NamedTuple):
    topic: str
    key: bytes
    value: bytes
    # when the producer sent it, in milliseconds
    ts: int


def to_line(record: Recorded) -> str:
    # surrogateescape keeps any byte, so a broken record is replayed as broken as it was
    return json.dumps(
        {
            "topic": record.topic,
            "key": record.key.decode(errors="surrogateescape"),
            "value": record.value.decode(errors="surrogateescape"),
            "ts": record.ts,
        }
    )


def from_line(line: str) -> Recorded:
    fields = json.loads(line)
    return Recorded(
        fields["topic"],
        fields["key"].encode(errors="surrogateescape"),
        fields["value"].encode(errors="surrogateescape"),
        fields["ts"],
    )


def merge(partitions: Iterable[Iterable[Recorded]]) -> Iterator[Recorded]:
    """Interleaves partitions by time without reordering any of them."""
    # only the head of each partition is compared, so a timestamp that steps back
    # cannot move a record in front of an earlier offset
    return heapq.merge(*partitions, key=attrgetter("ts"))


def consumer_lag(
    ends: Mapping[tuple[str, int], int], committed: Mapping[tuple[str, int], int | None]
) -> int:
    return sum(end - (committed.get(partition) or 0) for partition, end in ends.items())


class Sample(NamedTuple):
    seconds: float
    lag: int


@dataclass(frozen=True)
class Summary:
    total: int
    seconds: float
    events_per_second: float
    # leaves out the time the service took to start; unknown for very short runs
    steady_events_per_second: float | None
    samples: tuple[Sample, ...]


def summarize(total: int, samples: Sequence[Sample]) -> Summary:
    done = next((sample for sample in samples if sample.lag == 0), None)
    if done is None:
        left = samples[-1].lag if samples else total
        raise ValueError(f"the backlog was not drained, {left} events left")
    started = next(sample for sample in samples if sample.lag < total)
    steady = None
    if done.seconds > started.seconds:
        steady = started.lag / (done.seconds - started.seconds)
    return Summary(total, done.seconds, total / done.seconds, steady, tuple(samples))


@dataclass(frozen=True)
class Totals:
    """Sums that must survive the pipeline, whatever order the events arrive in."""

    trades: int
    volume: Decimal
    liquidated_usd: Decimal


def _totals(payloads: Iterable[tuple[str, str | bytes]]) -> Totals:
    trades, volume, liquidated = 0, Decimal(0), Decimal(0)
    for topic, payload in payloads:
        try:
            if topic == kafka.TRADES:
                trades += 1
                volume += Trade.model_validate_json(payload).qty
            elif topic == kafka.LIQUIDATIONS:
                liquidation = Liquidation.model_validate_json(payload)
                liquidated += liquidation.price * liquidation.qty
        except ValueError:
            # an unreadable record still takes a place on its topic, but has no size
            continue
    return Totals(trades, volume, liquidated)


def recorded_totals(records: Iterable[Recorded]) -> Totals:
    return _totals((record.topic, record.value) for record in records)


def dead_totals(letters: Iterable[DeadLetter]) -> Totals:
    return _totals((letter.stream, letter.payload) for letter in letters)


def problems(expected: Totals, stored: Totals, dead: Totals) -> list[str]:
    """Says what was lost or counted twice between the recording and the database."""
    checks: list[tuple[str, Decimal | int, Decimal | int, Decimal | int]] = [
        ("trades", expected.trades, stored.trades, dead.trades),
        ("volume", expected.volume, stored.volume, dead.volume),
        ("liquidations, USD", expected.liquidated_usd, stored.liquidated_usd, dead.liquidated_usd),
    ]
    return [
        f"{name}: recorded {want}, stored {got} and {rejected} in the dead letters"
        for name, want, got, rejected in checks
        if got + rejected != want
    ]


def speedup_ceiling(sizes: Sequence[int], aggregators: int) -> float:
    """How many times faster than one the aggregators could get, given events per partition."""
    # the range assignor hands out neighbouring partitions, the first members get one more
    share, extra = divmod(len(sizes), aggregators)
    loads, start = [], 0
    for member in range(aggregators):
        end = start + share + (member < extra)
        loads.append(sum(sizes[start:end]))
        start = end
    return sum(sizes) / max(loads)


def assigned_counts(log: str) -> list[int]:
    """How many partitions an aggregator got, every time it was given some."""
    counts = []
    for line in log.splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and entry.get("event") == "partitions assigned":
            counts.append(int(entry["count"]))
    return counts


def group_problems(assigned: Sequence[Sequence[int]], partitions: int) -> list[str]:
    """Says why a run did not measure all the aggregators working side by side."""
    found = []
    for number, counts in enumerate(assigned, start=1):
        if len(counts) != 1:
            found.append(
                f"aggregator {number} was assigned partitions {len(counts)} times, not once"
            )
        elif not counts[0]:
            found.append(f"aggregator {number} got no partitions")
    held = sum(counts[-1] for counts in assigned if counts)
    if not found and held != partitions:
        found.append(f"the aggregators held {held} of {partitions} partitions")
    return found


@dataclass(frozen=True)
class Server:
    """What a small server hands to each part of the stack."""

    vcpus: int
    kafka_cpus: float
    postgres_cpus: float
    aggregators: int
    aggregator_cpus: float
    # the same on every size: it is the processors being compared, memory must not run out
    kafka_memory_mb: int = 1536
    kafka_heap_mb: int = 1024
    postgres_memory_mb: int = 1024
    aggregator_memory_mb: int = 512


_SIZES = (2, 4, 8)


def server_of(vcpus: int) -> Server:
    """A quarter to Kafka, a quarter to PostgreSQL, the rest to aggregators of one CPU."""
    if vcpus not in _SIZES:
        raise ValueError(f"a server has 2, 4 or 8 vCPU, not {vcpus}")
    quarter = vcpus / 4
    return Server(vcpus, quarter, quarter, aggregators=vcpus // 2, aggregator_cpus=1)


def cpu_percent(before_ns: int, after_ns: int, seconds: float, limit: float) -> float:
    """CPU time used between two readings of a container's counter, against its limit."""
    if seconds <= 0:
        raise ValueError(f"no time has passed, {seconds} seconds")
    if after_ns < before_ns:
        raise ValueError("the counter went back, the container was probably restarted")
    return (after_ns - before_ns) / (seconds * 1e9 * limit) * 100
