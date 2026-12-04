import logging
import sys

import structlog


def configure_logging(level: str) -> None:
    number = logging.getLevelNamesMapping()[level.upper()]
    # libraries such as aiokafka log through the standard module
    logging.basicConfig(level=number, format="%(message)s", stream=sys.stdout)
    # otherwise every REST poll prints a plain text line
    logging.getLogger("httpx").setLevel(logging.WARNING)
    # its debug lines carry request paths, and the telegram one holds the token
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(number),
    )
