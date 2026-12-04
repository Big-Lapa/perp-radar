import random
from collections.abc import Callable


def backoff_delay(
    attempt: int,
    *,
    base: float = 1.0,
    cap: float = 30.0,
    rand: Callable[[], float] = random.random,
) -> float:
    """Exponential delay with jitter over the upper half of the interval."""
    # the exponent is bounded so a long outage cannot overflow a float
    ceiling = min(cap, base * 2.0 ** min(attempt, 32))
    return ceiling / 2 * (1 + rand())
