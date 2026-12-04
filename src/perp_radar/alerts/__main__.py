import asyncio
from contextlib import suppress
from datetime import timedelta

import structlog
from prometheus_client import REGISTRY, start_http_server

from perp_radar.alerts.rules import Thresholds
from perp_radar.alerts.runner import AlertRunner
from perp_radar.alerts.store import Alerts
from perp_radar.config import Settings
from perp_radar.logging import configure_logging

log = structlog.get_logger()


def thresholds_of(settings: Settings) -> Thresholds:
    return Thresholds(
        basis_z=settings.alert_basis_z,
        basis_min=settings.alert_basis_min,
        funding=settings.alert_funding,
        liquidation_ratio=settings.alert_liquidation_ratio,
        liquidation_min_usd=settings.alert_liquidation_min_usd,
        liquidation_min_usd_by_symbol=settings.alert_liquidation_min_usd_by_symbol,
        oi_change=settings.alert_oi_change,
    )


def cooldowns_of(settings: Settings) -> dict[str, timedelta]:
    minutes = {
        "basis": settings.alert_basis_cooldown_minutes,
        "funding": settings.alert_funding_cooldown_minutes,
        "liquidations": settings.alert_liquidation_cooldown_minutes,
        "open_interest": settings.alert_oi_cooldown_minutes,
    }
    return {rule: timedelta(minutes=value) for rule, value in minutes.items()}


async def run(settings: Settings) -> None:
    store = Alerts(settings.database_url)
    runner = AlertRunner(
        store,
        thresholds=thresholds_of(settings),
        cooldowns=cooldowns_of(settings),
        max_age=timedelta(seconds=settings.alerts_max_age_seconds),
        registry=REGISTRY,
    )
    try:
        log.info("alerts started", poll_seconds=settings.alerts_poll_seconds)
        await runner.run(interval=timedelta(seconds=settings.alerts_poll_seconds))
    finally:
        await store.close()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    start_http_server(settings.alerts_metrics_port, addr="127.0.0.1")
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
