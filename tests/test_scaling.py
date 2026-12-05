"""Measuring several aggregators: the best they could do and whether all of them took part."""

import json
from pathlib import Path
from typing import NoReturn

import pytest

from tools import replay as replaying
from tools.loadtest import assigned_counts, group_problems, speedup_ceiling

# events per partition in the shape of a real recording: six symbols, two partitions unused
SKEWED = [390, 152, 47, 0, 0, 411]


@pytest.mark.parametrize(
    ("aggregators", "busiest"),
    [
        (1, 1000),
        # partitions 0-2 against 3-5
        (2, 589),
        # 0-1, 2-3 and 4-5
        (3, 542),
        # the first two take two partitions each, the others one
        (4, 542),
        (6, 411),
    ],
)
def test_nobody_finishes_before_the_busiest_aggregator(aggregators: int, busiest: int) -> None:
    assert speedup_ceiling(SKEWED, aggregators) == pytest.approx(1000 / busiest)


def test_an_even_load_over_an_uneven_split() -> None:
    assert speedup_ceiling([1, 1, 1, 1, 1, 1], 4) == pytest.approx(3)


def line(event: str, **fields: object) -> str:
    return json.dumps({**fields, "event": event, "level": "info"})


def test_assignments_are_read_from_the_log_of_an_aggregator() -> None:
    log = "\n".join(
        [
            line("aggregator started", topics=["md.trades"]),
            # aiokafka writes plain text into the same file
            "Updating subscribed topics to: frozenset({'md.trades'})",
            line("partitions assigned", count=18),
            line("bars written", count=7),
            "{not json",
            line("partitions assigned", count=9),
            "",
        ]
    )

    assert assigned_counts(log) == [18, 9]


def test_a_log_without_an_assignment() -> None:
    assert assigned_counts(line("aggregator started")) == []


def test_a_group_that_settled_at_once() -> None:
    assert group_problems([[9], [9]], 18) == []


@pytest.mark.parametrize(
    ("assigned", "words"),
    [
        # one started alone and had to give half away
        ([[18, 9], [9]], ["aggregator 1", "2 times"]),
        # never joined
        ([[18], []], ["aggregator 2", "0 times"]),
        # joined and was left with nothing to do
        ([[18], [0]], ["aggregator 2", "no partitions"]),
        # someone else holds the rest
        ([[9], [6]], ["15 of 18"]),
    ],
)
def test_a_run_with_an_unsettled_group_does_not_count(
    assigned: list[list[int]], words: list[str]
) -> None:
    [problem] = group_problems(assigned, 18)

    for word in words:
        assert word in problem


@pytest.mark.parametrize("aggregators", [0, 7])
def test_more_aggregators_than_partitions_are_refused_before_anything_starts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, aggregators: int
) -> None:
    def started(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("a container was started")

    monkeypatch.setattr(replaying, "broker", started)
    monkeypatch.setattr(replaying, "postgres", started)

    with pytest.raises(ValueError, match="between 1 and 6"):
        replaying.replay(tmp_path / "missing.jsonl", tmp_path, aggregators=aggregators)
