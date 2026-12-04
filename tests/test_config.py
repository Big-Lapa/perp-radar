import pytest
from pydantic import ValidationError

from perp_radar.config import Settings


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SYMBOLS", raising=False)


def load() -> Settings:
    # tests must not pick up a developer's local .env
    return Settings(_env_file=None)


def test_default_symbols() -> None:
    assert load().symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


def test_symbols_are_a_comma_separated_list(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SYMBOLS", " btcusdt, ETHUSDT,,btcusdt ")

    assert load().symbols == ["BTCUSDT", "ETHUSDT"]


@pytest.mark.parametrize("value", ["", " , "])
def test_empty_symbol_list_is_rejected(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv("SYMBOLS", value)

    with pytest.raises(ValidationError):
        load()


def test_aggregator_defaults() -> None:
    settings = load()

    assert settings.database_url.startswith("postgresql+asyncpg://")
    assert settings.bar_grace_seconds == 5
    assert settings.retention_days == 90


@pytest.mark.parametrize(("name", "value"), [("BAR_GRACE_SECONDS", "-1"), ("RETENTION_DAYS", "0")])
def test_nonsense_aggregator_settings_are_rejected(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)

    with pytest.raises(ValidationError):
        load()


def test_ingestor_defaults() -> None:
    settings = load()

    assert settings.binance_ws_url.startswith("wss://fstream.binance.com/market/")
    assert settings.bybit_rest_url == "https://api.bybit.com"
    assert settings.binance_rest_url == "https://fapi.binance.com"
    assert (settings.bybit_metrics_port, settings.binance_metrics_port) == (9101, 9102)
    assert settings.rest_weight_per_minute == 600


def test_empty_rest_budget_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REST_WEIGHT_PER_MINUTE", "0")

    with pytest.raises(ValidationError):
        load()


def test_api_defaults() -> None:
    settings = load()

    # no authentication, so it must not listen on the network unless asked to
    assert (settings.api_host, settings.api_port) == ("127.0.0.1", 8000)
    assert settings.stale_after_seconds == 60


def test_zero_freshness_window_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STALE_AFTER_SECONDS", "0")

    with pytest.raises(ValidationError):
        load()
