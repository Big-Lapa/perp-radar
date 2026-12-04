from datetime import timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from perp_radar.alerts.__main__ import cooldowns_of, thresholds_of
from perp_radar.alerts.rules import Thresholds
from perp_radar.config import Settings
from perp_radar.notifier.telegram import credentials


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "ALERT_FUNDING"):
        monkeypatch.delenv(name, raising=False)


def load() -> Settings:
    # tests must not pick up a developer's local .env
    return Settings(_env_file=None)


def test_alert_defaults() -> None:
    settings = load()

    assert thresholds_of(settings) == Thresholds()
    assert cooldowns_of(settings) == {
        "basis": timedelta(hours=1),
        "funding": timedelta(hours=8),
        "liquidations": timedelta(minutes=30),
        "open_interest": timedelta(hours=1),
    }
    assert (settings.alerts_poll_seconds, settings.alerts_max_age_seconds) == (5, 300)
    assert settings.telegram_max_age_seconds == 3600
    assert (settings.alerts_metrics_port, settings.notifier_metrics_port) == (9103, 9104)


def test_thresholds_and_cooldowns_come_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ALERT_FUNDING", "0")
    monkeypatch.setenv("ALERT_BASIS_Z", "4.5")
    monkeypatch.setenv("ALERT_OI_CHANGE", "0.1")
    monkeypatch.setenv("ALERT_FUNDING_COOLDOWN_MINUTES", "10")

    settings = load()

    thresholds = thresholds_of(settings)
    assert (thresholds.funding, thresholds.basis_z, thresholds.oi_change) == (
        0,
        4.5,
        Decimal("0.1"),
    )
    assert cooldowns_of(settings)["funding"] == timedelta(minutes=10)


def test_liquidation_minimum_by_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ALERT_LIQUIDATION_MIN_USD_BY_SYMBOL", " btcusdt=5000000, SOLUSDT=250000,")

    assert thresholds_of(load()).liquidation_min_usd_by_symbol == {
        "BTCUSDT": 5_000_000,
        "SOLUSDT": 250_000,
    }


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ALERT_LIQUIDATION_MIN_USD_BY_SYMBOL", "BTCUSDT"),
        ("ALERT_LIQUIDATION_MIN_USD_BY_SYMBOL", "BTCUSDT=lots"),
        ("ALERT_FUNDING", "-0.001"),
        ("ALERTS_POLL_SECONDS", "0"),
        ("ALERT_FUNDING_COOLDOWN_MINUTES", "0"),
    ],
)
def test_nonsense_alert_settings_are_rejected(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValidationError):
        load()


@pytest.mark.parametrize(
    ("given", "missing"),
    [
        ({}, ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"]),
        ({"TELEGRAM_BOT_TOKEN": "1:a"}, ["TELEGRAM_CHAT_ID"]),
        ({"TELEGRAM_CHAT_ID": "42", "TELEGRAM_BOT_TOKEN": ""}, ["TELEGRAM_BOT_TOKEN"]),
    ],
)
def test_notifier_names_the_missing_variables(
    monkeypatch: pytest.MonkeyPatch, given: dict[str, str], missing: list[str]
) -> None:
    for name, value in given.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=", ".join(missing)):
        credentials(load())


def test_token_does_not_show_up_when_settings_are_printed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "123456:test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "42")

    settings = load()

    assert "test-token" not in repr(settings)
    assert credentials(settings) == ("123456:test-token", "42")
