from datetime import UTC, datetime, timedelta, timezone

import pytest

from perp_radar.api.timeframes import RangeError, Timeframe, resolve_range

NOW = datetime(2026, 1, 15, 12, 34, 56, tzinfo=UTC)


def utc(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(2026, 1, 15, hour, minute, second, tzinfo=UTC)


@pytest.mark.parametrize(
    ("value", "duration"),
    [("1m", timedelta(minutes=1)), ("1h", timedelta(hours=1)), ("4h", timedelta(hours=4))],
)
def test_timeframes_and_their_length(value: str, duration: timedelta) -> None:
    assert Timeframe(value).duration == duration


@pytest.mark.parametrize(("tf", "end"), [("1m", utc(12, 35)), ("1h", utc(13)), ("4h", utc(16))])
def test_default_range_is_500_intervals_ending_with_the_current_one(tf: str, end: datetime) -> None:
    timeframe = Timeframe(tf)

    assert resolve_range(timeframe, None, None, NOW) == (end - 500 * timeframe.duration, end)


def test_start_is_rounded_down_and_end_up() -> None:
    assert resolve_range(Timeframe.H1, utc(9, 7), utc(11, 59, 59), NOW) == (utc(9), utc(12))


def test_aligned_bounds_stay_where_they_are() -> None:
    assert resolve_range(Timeframe.H4, utc(8), utc(16), NOW) == (utc(8), utc(16))


def test_intervals_are_counted_in_utc_whatever_offset_was_sent() -> None:
    moscow = timezone(timedelta(hours=3))
    start = datetime(2026, 1, 15, 13, 0, tzinfo=moscow)  # 10:00 UTC
    end = datetime(2026, 1, 15, 16, 0, tzinfo=moscow)  # 13:00 UTC

    resolved = resolve_range(Timeframe.H4, start, end, NOW)

    assert resolved == (utc(8), utc(16))
    assert all(moment.utcoffset() == timedelta(0) for moment in resolved)


def test_only_an_end_still_gives_500_intervals() -> None:
    assert resolve_range(Timeframe.M1, None, utc(10), NOW) == (
        utc(10) - timedelta(minutes=500),
        utc(10),
    )


def test_only_a_start_runs_up_to_now() -> None:
    assert resolve_range(Timeframe.H1, utc(9, 30), None, NOW) == (utc(9), utc(13))


def test_range_inside_one_interval_gives_that_interval() -> None:
    assert resolve_range(Timeframe.H1, utc(9, 10), utc(9, 20), NOW) == (utc(9), utc(10))


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (utc(10), utc(9)),
        (utc(9, 0, 30), utc(9, 0, 30)),
        # no end means now, and this start has not happened yet
        (utc(13), None),
    ],
)
def test_empty_or_backwards_range_is_refused(start: datetime, end: datetime | None) -> None:
    with pytest.raises(RangeError):
        resolve_range(Timeframe.M1, start, end, NOW)


@pytest.mark.parametrize("bound", ["start", "end"])
def test_time_without_a_zone_is_refused(bound: str) -> None:
    naive = datetime(2026, 1, 15, 9, 0)
    start, end = (naive, None) if bound == "start" else (None, naive)

    with pytest.raises(RangeError):
        resolve_range(Timeframe.M1, start, end, NOW)


def test_5000_intervals_are_allowed() -> None:
    start = utc(0) - 5000 * timedelta(minutes=1)

    assert resolve_range(Timeframe.M1, start, utc(0), NOW) == (start, utc(0))


def test_more_than_5000_intervals_are_refused() -> None:
    start = utc(0) - 5001 * timedelta(minutes=1)

    with pytest.raises(RangeError, match="5000"):
        resolve_range(Timeframe.M1, start, utc(0), NOW)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (None, datetime(1, 1, 1, tzinfo=UTC)),
        (datetime(9999, 12, 31, 23, 0, tzinfo=UTC), datetime(9999, 12, 31, 23, 59, tzinfo=UTC)),
    ],
)
def test_dates_at_the_edge_of_the_calendar_are_refused(
    start: datetime | None, end: datetime
) -> None:
    with pytest.raises(RangeError):
        resolve_range(Timeframe.H4, start, end, NOW)
