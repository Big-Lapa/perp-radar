from decimal import Decimal
from typing import Annotated

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

NonNegative = Annotated[Decimal, Field(ge=0)]
Minutes = Annotated[int, Field(gt=0)]


class Settings(BaseSettings):
    # .env also holds variables that only docker compose reads
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # NoDecode: a plain comma-separated list instead of JSON
    symbols: Annotated[list[str], NoDecode, Field(min_length=1)] = [
        "BTCUSDT",
        "ETHUSDT",
        "SOLUSDT",
    ]
    kafka_bootstrap_servers: str = "localhost:9092"
    bybit_ws_url: str = "wss://stream.bybit.com/v5/public/linear"
    database_url: str = "postgresql+asyncpg://perp_radar:perp_radar@localhost:5432/perp_radar"
    bar_grace_seconds: Annotated[float, Field(ge=0)] = 5
    retention_days: Annotated[int, Field(gt=0)] = 90
    bybit_rest_url: str = "https://api.bybit.com"
    binance_ws_url: str = "wss://fstream.binance.com/market/ws"
    binance_rest_url: str = "https://fapi.binance.com"
    rest_weight_per_minute: Annotated[int, Field(gt=0)] = 600
    bybit_metrics_port: int = 9101
    binance_metrics_port: int = 9102
    # the api has no authentication, expose it only on purpose
    api_host: str = "127.0.0.1"
    api_port: int = 8000
    stale_after_seconds: Annotated[float, Field(gt=0)] = 60
    log_level: str = "INFO"

    alerts_poll_seconds: Annotated[float, Field(gt=0)] = 5
    # older minutes are history, for example while the aggregator catches up
    alerts_max_age_seconds: Annotated[float, Field(gt=0)] = 300
    alert_basis_z: Annotated[float, Field(ge=0)] = 3
    # fractions: 0.001 is 0.1%
    alert_basis_min: NonNegative = Decimal("0.001")
    alert_funding: NonNegative = Decimal("0.0005")
    alert_oi_change: NonNegative = Decimal("0.03")
    alert_liquidation_ratio: NonNegative = Decimal("5")
    alert_liquidation_min_usd: NonNegative = Decimal("1000000")
    alert_liquidation_min_usd_by_symbol: Annotated[dict[str, NonNegative], NoDecode] = {}
    alert_basis_cooldown_minutes: Minutes = 60
    alert_funding_cooldown_minutes: Minutes = 480
    alert_liquidation_cooldown_minutes: Minutes = 30
    alert_oi_cooldown_minutes: Minutes = 60
    alerts_metrics_port: int = 9103

    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str | None = None
    telegram_api_url: str = "https://api.telegram.org"
    telegram_max_age_seconds: Annotated[float, Field(gt=0)] = 3600
    notifier_metrics_port: int = 9104

    @field_validator("symbols", mode="before")
    @classmethod
    def split_symbols(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        symbols = (part.strip().upper() for part in value.split(","))
        return list(dict.fromkeys(s for s in symbols if s))

    @field_validator("alert_liquidation_min_usd_by_symbol", mode="before")
    @classmethod
    def split_amounts(cls, value: object) -> object:
        """Reads `BTCUSDT=5000000,SOLUSDT=250000`."""
        if not isinstance(value, str):
            return value
        amounts = {}
        for part in filter(None, (p.strip() for p in value.split(","))):
            symbol, separator, amount = part.partition("=")
            if not separator:
                raise ValueError(f"expected SYMBOL=amount, got {part!r}")
            amounts[symbol.strip().upper()] = amount.strip()
        return amounts
