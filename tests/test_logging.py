import json
import logging
from collections.abc import Iterator

import pytest
import structlog

from perp_radar.logging import configure_logging

LIBRARIES = ("httpx", "httpcore")


@pytest.fixture(autouse=True)
def restore() -> Iterator[None]:
    levels = {name: logging.getLogger(name).level for name in LIBRARIES}
    yield
    for name, level in levels.items():
        logging.getLogger(name).setLevel(level)
    structlog.reset_defaults()


def test_events_are_json_lines_with_level_and_time(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("info")

    structlog.get_logger().info("connected", exchange="bybit")

    line = json.loads(capsys.readouterr().out)
    assert (line["event"], line["exchange"], line["level"]) == ("connected", "bybit", "info")
    assert line["timestamp"].endswith("Z")


def test_events_below_the_level_are_dropped(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("WARNING")

    structlog.get_logger().info("connected")

    assert capsys.readouterr().out == ""


def test_exceptions_are_written_with_their_traceback(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")

    try:
        raise ValueError("boom")
    except ValueError:
        structlog.get_logger().exception("failed")

    assert "ValueError: boom" in json.loads(capsys.readouterr().out)["exception"]


@pytest.mark.parametrize("name", LIBRARIES)
def test_http_libraries_stay_quiet_even_when_debugging(name: str) -> None:
    configure_logging("DEBUG")

    assert logging.getLogger(name).level == logging.WARNING


def test_unknown_level_is_refused() -> None:
    with pytest.raises(KeyError):
        configure_logging("loud")
