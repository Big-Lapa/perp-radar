from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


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

    @field_validator("symbols", mode="before")
    @classmethod
    def split_symbols(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        symbols = (part.strip().upper() for part in value.split(","))
        return list(dict.fromkeys(s for s in symbols if s))
