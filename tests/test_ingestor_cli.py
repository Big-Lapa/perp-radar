import pytest

from perp_radar.ingestor.__main__ import parse_exchange


@pytest.mark.parametrize("exchange", ["bybit", "binance"])
def test_exchange_is_taken_from_the_command_line(exchange: str) -> None:
    assert parse_exchange([exchange]) == exchange


@pytest.mark.parametrize("argv", [[], ["okx"], ["bybit", "binance"]])
def test_anything_else_prints_usage_and_exits(
    argv: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_:
        parse_exchange(argv)

    assert exit_.value.code == 2
    assert "usage" in capsys.readouterr().err.lower()
