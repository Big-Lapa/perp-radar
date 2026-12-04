from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Literal

Stream = Literal["trades", "tickers"]
# liquidations are left out: hours without any are normal
STREAMS: tuple[Stream, ...] = ("trades", "tickers")


class SymbolWatchdog:
    """Notices a symbol or stream that went quiet while the connection looks fine."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        started_at: datetime,
        limit: timedelta = timedelta(seconds=60),
    ) -> None:
        self._limit = limit
        self._last = {(symbol, stream): started_at for symbol in symbols for stream in STREAMS}
        self._silent: set[tuple[str, Stream]] = set()

    def seen(self, symbol: str, stream: Stream, now: datetime) -> bool:
        """Returns True when this ends a silence."""
        key = (symbol, stream)
        if key not in self._last:
            return False
        self._last[key] = now
        recovered = key in self._silent
        self._silent.discard(key)
        return recovered

    def check(self, now: datetime) -> list[tuple[str, Stream]]:
        """Returns streams that have just become silent."""
        silent = sorted(
            key
            for key, last in self._last.items()
            if key not in self._silent and now - last > self._limit
        )
        self._silent.update(silent)
        return silent
