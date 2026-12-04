"""Bar intervals and the time range of a bars request. No I/O here."""

from datetime import UTC, datetime, timedelta
from enum import StrEnum

MAX_BARS = 5000
DEFAULT_BARS = 500
# the same origin date_bin() gets, so python and sql agree on where an interval starts
ORIGIN = datetime(2000, 1, 1, tzinfo=UTC)


class Timeframe(StrEnum):
    M1 = "1m"
    H1 = "1h"
    H4 = "4h"

    @property
    def duration(self) -> timedelta:
        return _DURATIONS[self]


_DURATIONS = {
    Timeframe.M1: timedelta(minutes=1),
    Timeframe.H1: timedelta(hours=1),
    Timeframe.H4: timedelta(hours=4),
}


class RangeError(ValueError):
    pass


def resolve_range(
    tf: Timeframe, start: datetime | None, end: datetime | None, now: datetime
) -> tuple[datetime, datetime]:
    """Widens the requested range to whole intervals, start included and end excluded."""
    if any(moment is not None and moment.utcoffset() is None for moment in (start, end)):
        raise RangeError("times must carry a time zone")
    requested_end = now if end is None else end
    if start is not None and start >= requested_end:
        raise RangeError("from must be earlier than to")
    step = tf.duration
    try:
        upper = _round_up(requested_end.astimezone(UTC), step)
        lower = upper - DEFAULT_BARS * step if start is None else _round_down(start, step)
    except OverflowError as error:
        raise RangeError("time is out of range") from error
    if (upper - lower) // step > MAX_BARS:
        raise RangeError(f"at most {MAX_BARS} bars per request, narrow the range")
    return lower, upper


def _round_down(moment: datetime, step: timedelta) -> datetime:
    moment = moment.astimezone(UTC)
    return moment - (moment - ORIGIN) % step


def _round_up(moment: datetime, step: timedelta) -> datetime:
    floor = _round_down(moment, step)
    return floor if floor == moment else floor + step
