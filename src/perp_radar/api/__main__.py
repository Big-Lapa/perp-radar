import asyncio
from contextlib import suppress
from datetime import timedelta

import structlog
import uvicorn
from prometheus_client import REGISTRY

from perp_radar.api.app import create_app
from perp_radar.api.queries import Queries
from perp_radar.config import Settings
from perp_radar.logging import configure_logging

log = structlog.get_logger()


async def run(settings: Settings) -> None:
    queries = Queries(settings.database_url)
    app = create_app(
        queries,
        stale_after=timedelta(seconds=settings.stale_after_seconds),
        registry=REGISTRY,
    )
    # log_config=None keeps our logging setup; its startup chatter is plain text, and
    # requests are counted in /metrics instead of an access log
    config = uvicorn.Config(
        app,
        host=settings.api_host,
        port=settings.api_port,
        log_config=None,
        log_level="warning",
        access_log=False,
    )
    try:
        log.info("api started", host=settings.api_host, port=settings.api_port)
        await uvicorn.Server(config).serve()
    finally:
        await queries.close()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    with suppress(KeyboardInterrupt):
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
