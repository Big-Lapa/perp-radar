import pytest

from perp_radar.ingestor.backoff import backoff_delay


@pytest.mark.parametrize(("attempt", "ceiling"), [(0, 1.0), (1, 2.0), (2, 4.0), (4, 16.0)])
def test_ceiling_doubles_with_every_attempt(attempt: int, ceiling: float) -> None:
    assert backoff_delay(attempt, base=1.0, cap=30.0, rand=lambda: 1.0) == ceiling


@pytest.mark.parametrize("attempt", [5, 50, 100_000])
def test_delay_is_capped_even_after_a_long_outage(attempt: int) -> None:
    assert backoff_delay(attempt, base=1.0, cap=30.0, rand=lambda: 1.0) == 30.0


# jitter covers the upper half, so a retry never fires immediately
@pytest.mark.parametrize(("rand", "delay"), [(0.0, 4.0), (0.5, 6.0), (1.0, 8.0)])
def test_jitter_stays_within_half_to_full_delay(rand: float, delay: float) -> None:
    assert backoff_delay(3, base=1.0, cap=30.0, rand=lambda: rand) == delay


def test_default_jitter_is_random_and_bounded() -> None:
    delays = {backoff_delay(3, base=1.0, cap=30.0) for _ in range(200)}

    assert len(delays) > 1
    assert all(4.0 <= d <= 8.0 for d in delays)
