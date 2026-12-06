"""The stack in containers with limits, the way a small server would run it.

Needs Docker and is only run when asked for: uv run pytest -m e2e
"""

from decimal import Decimal
from pathlib import Path

import pytest

from perp_radar.kafka import to_record
from tests.e2e.stack import (
    aggregator_container,
    aggregator_image,
    broker,
    postgres,
    private_network,
)
from tests.e2e.test_replay import FIRST, SECOND
from tools.loadtest import Recorded, Totals, server_of, to_line
from tools.replay import replay

pytestmark = pytest.mark.e2e

MIB = 1024 * 1024


@pytest.fixture
def recording(tmp_path: Path) -> Path:
    path = tmp_path / "small.jsonl"
    lines = []
    for number, event in enumerate(FIRST + SECOND):
        record = to_record(event)
        lines.append(to_line(Recorded(record.topic, record.key, record.value, number)))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_every_container_runs_inside_what_it_was_given(tmp_path: Path) -> None:
    with (
        private_network() as network,
        broker(6, network=network, cpus=0.5, memory_mb=1536, heap_mb=1024) as cluster,
        postgres(network=network, cpus=0.5, memory_mb=1024) as database,
        aggregator_container(
            cluster, database, aggregator_image(), network, tmp_path, cpus=1, memory_mb=512
        ) as service,
    ):
        assert cluster.limits() == (0.5, 1536 * MIB)
        assert database.limits() == (0.5, 1024 * MIB)
        assert service.limits() == (1.0, 512 * MIB)
        # reached the broker over the private network, not over the port of the host
        assert cluster.internal_address == "kafka:19092"
        assert service.alive


def test_a_recording_gives_the_same_bars_on_a_small_server(recording: Path, tmp_path: Path) -> None:
    report = replay(recording, tmp_path, server=server_of(4))

    assert report.problems == []
    assert report.stored == report.expected == Totals(5, Decimal(9), Decimal(200))
    assert report.dead_letters == 0
    assert report.bars == 3
    assert report.summary.samples[-1].lag == 0
    # two containers, half of the 18 partitions each
    assert report.assigned == [9, 9]
    assert (tmp_path / "aggregator-1" / "aggregator.log").exists()
    assert (tmp_path / "aggregator-2" / "aggregator.log").exists()
    # share of what each kind of container was allowed, the aggregators averaged
    assert set(report.utilization) == {"kafka", "postgres", "aggregator"}
    for percent in report.utilization.values():
        assert 0 <= percent <= 110


def test_without_a_server_nothing_is_said_about_containers(recording: Path, tmp_path: Path) -> None:
    report = replay(recording, tmp_path)

    assert report.problems == []
    assert report.utilization == {}
