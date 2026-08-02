"""
framework/common/logger.py

Centralised logging for the lakehouse framework using loguru.
All modules import `get_logger(__name__)` — never configure
loguru directly in application code.

Usage:
    from framework.common.logger import get_logger
    log = get_logger(__name__)
    log.info("Loading file {file}", file="plan_data.csv")
"""

import os
import sys
from pathlib import Path

from loguru import logger


# ──────────────────────────────────────────────────────────────
# Constants
# ──────────────────────────────────────────────────────────────
_LOG_LEVEL   = os.getenv("LOG_LEVEL", "INFO").upper()
_LOG_DIR     = Path(os.getenv("LOG_DIR", "logs"))
_LOG_FILE    = _LOG_DIR / "lakehouse_{time:YYYY-MM-DD}.log"

# Loguru format — structured, human-readable
_CONSOLE_FMT = (
    "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
    "<level>{level: <8}</level> | "
    "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
    "<level>{message}</level>"
)
_FILE_FMT = (
    "{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | "
    "{name}:{function}:{line} | {message}"
)


def _configure_logger() -> None:
    """Set up console and rotating file sinks exactly once."""
    logger.remove()  # remove default sink

    # Console sink
    logger.add(
        sys.stderr,
        level=_LOG_LEVEL,
        format=_CONSOLE_FMT,
        colorize=True,
        backtrace=True,
        diagnose=True,
    )

    # File sink — rotates daily, retained for 30 days
    _LOG_DIR.mkdir(parents=True, exist_ok=True)
    logger.add(
        str(_LOG_FILE),
        level=_LOG_LEVEL,
        format=_FILE_FMT,
        rotation="00:00",       # rotate at midnight
        retention="30 days",
        compression="zip",
        backtrace=True,
        diagnose=False,         # avoid writing sensitive data to file
        enqueue=True,           # thread-safe async writes
    )


# Configure once at import time
_configure_logger()


def get_logger(name: str):
    """
    Return a loguru logger bound to the given name (module path).

    Args:
        name: Typically __name__ from the calling module.

    Returns:
        A loguru logger instance with the `name` context bound.
    """
    return logger.bind(name=name)
