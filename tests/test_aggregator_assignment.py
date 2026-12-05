"""How the topics are shared between several aggregators."""

from typing import Any

import pytest
from aiokafka.coordinator.assignors.roundrobin import RoundRobinPartitionAssignor
from aiokafka.coordinator.protocol import ConsumerProtocolMemberMetadata

from perp_radar.aggregator import __main__ as service
from perp_radar.aggregator.consumer import TOPICS
from perp_radar.config import Settings

# as in docker compose
PARTITIONS = 6


class Idle:
    """Stands in for everything the service opens, and does nothing."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        pass

    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def close(self) -> None:
        pass

    async def run(self) -> None:
        pass


class Cluster:
    def partitions_for_topic(self, topic: str) -> set[int]:
        return set(range(PARTITIONS))


async def consumer_options(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """What the service passes to its consumer."""
    options: dict[str, Any] = {}

    class Consumer(Idle):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            options.update(kwargs)

    monkeypatch.setattr(service, "AIOKafkaConsumer", Consumer)
    for name in ("AIOKafkaProducer", "Database", "AggregatorService"):
        monkeypatch.setattr(service, name, Idle)
    await service.run(Settings(_env_file=None))
    return options


@pytest.mark.parametrize("aggregators", range(1, PARTITIONS + 2))
async def test_all_streams_of_a_symbol_go_to_one_aggregator(
    monkeypatch: pytest.MonkeyPatch, aggregators: int
) -> None:
    # a bar is written as a whole, so two processes holding parts of it would
    # overwrite each other
    options = await consumer_options(monkeypatch)
    # the first one is what a group of equal members settles on
    [assignor, *_] = options.get("partition_assignment_strategy", [RoundRobinPartitionAssignor])
    members = {
        f"aggregator-{n}": ConsumerProtocolMemberMetadata(0, TOPICS, b"")
        for n in range(aggregators)
    }

    owners: dict[int, set[str]] = {n: set() for n in range(PARTITIONS)}
    taken: list[tuple[str, int]] = []
    for member, assignment in assignor.assign(Cluster(), members).items():
        for topic, partitions in assignment.assignment:
            for number in partitions:
                owners[number].add(member)
                taken.append((topic, number))

    # the same key lands on the same partition number in every topic
    assert {number: len(found) for number, found in owners.items()} == dict.fromkeys(owners, 1)
    assert sorted(taken) == sorted((t, n) for t in TOPICS for n in range(PARTITIONS))
    # and there is no reason to leave an aggregator idle while partitions remain
    assert len(set().union(*owners.values())) == min(aggregators, PARTITIONS)
