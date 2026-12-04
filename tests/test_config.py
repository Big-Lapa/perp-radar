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
