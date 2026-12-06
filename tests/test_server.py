"""The small servers the load test runs on, and how busy their containers were."""

from pathlib import Path
from typing import NoReturn

import pytest

from tools import replay as replaying
from tools.loadtest import cpu_percent, server_of


@pytest.mark.parametrize(
    ("vcpus", "kafka", "postgres", "aggregators"),
    [(2, 0.5, 0.5, 1), (4, 1, 1, 2), (8, 2, 2, 4)],
)
def test_a_server_gives_a_quarter_to_kafka_a_quarter_to_postgres_and_the_rest_to_aggregators(
    vcpus: int, kafka: float, postgres: float, aggregators: int
) -> None:
    server = server_of(vcpus)

    assert server.vcpus == vcpus
    assert (server.kafka_cpus, server.postgres_cpus) == (kafka, postgres)
    assert (server.aggregators, server.aggregator_cpus) == (aggregators, 1)


@pytest.mark.parametrize("vcpus", [2, 4, 8])
def test_the_whole_server_is_handed_out(vcpus: int) -> None:
    server = server_of(vcpus)

    handed_out = (
        server.kafka_cpus + server.postgres_cpus + server.aggregators * server.aggregator_cpus
    )
    assert handed_out == vcpus


def test_memory_is_the_same_on_every_server() -> None:
    # it is the processors that are being compared, so memory must never be what runs out
    for vcpus in (2, 4, 8):
        server = server_of(vcpus)

        assert server.kafka_memory_mb == 1536
        # a Kafka heap that fits inside its container with room for the rest of the process
        assert server.kafka_heap_mb == 1024
        assert server.postgres_memory_mb == 1024
        assert server.aggregator_memory_mb == 512


@pytest.mark.parametrize("vcpus", [0, 1, 3, 16])
def test_other_sizes_are_refused(vcpus: int) -> None:
    with pytest.raises(ValueError, match="2, 4 or 8"):
        server_of(vcpus)


@pytest.mark.parametrize(
    ("before", "after", "seconds", "limit", "percent"),
    [
        # half a second of CPU in a second, with one CPU to spend
        (0, 500_000_000, 1.0, 1.0, 50),
        # the counter does not start from zero
        (7_000_000_000, 9_000_000_000, 2.0, 2.0, 50),
        # a quarter of the quota of half a CPU
        (0, 125_000_000, 1.0, 0.5, 25),
        # everything it was allowed
        (0, 4_000_000_000, 2.0, 2.0, 100),
        (5, 5, 3.0, 1.0, 0),
    ],
)
def test_cpu_is_counted_against_what_the_container_was_allowed(
    before: int, after: int, seconds: float, limit: float, percent: float
) -> None:
    assert cpu_percent(before, after, seconds, limit) == pytest.approx(percent)


def test_a_counter_that_went_back_is_not_a_measurement() -> None:
    # the container was restarted in between
    with pytest.raises(ValueError, match="counter"):
        cpu_percent(900, 100, 1.0, 1.0)


@pytest.mark.parametrize("seconds", [0.0, -1.0])
def test_no_time_has_no_percentage(seconds: float) -> None:
    with pytest.raises(ValueError, match="seconds"):
        cpu_percent(0, 100, seconds, 1.0)


def test_a_server_and_a_number_of_aggregators_are_two_ways_of_asking_for_the_same_thing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def started(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("a container was started")

    monkeypatch.setattr(replaying, "broker", started)
    monkeypatch.setattr(replaying, "postgres", started)

    with pytest.raises(ValueError, match="either"):
        replaying.replay(tmp_path / "missing.jsonl", tmp_path, aggregators=2, server=server_of(2))
