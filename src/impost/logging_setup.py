"""structlog configuration (impost A5)."""

from __future__ import annotations

import logging
import sys
from typing import Any

import structlog


def configure_logging(level: str = "INFO") -> None:
    """Use this once at process startup.

    Configures structlog + stdlib logging to emit JSON to stderr with
    ISO-8601 timestamps and contextual binding support.
    """
    # getattr(logging, ...) would raise a bare AttributeError naming neither
    # the bad value nor the valid ones — and would happily accept non-level
    # attributes like "WARN" or "raiseExceptions".
    log_level = logging.getLevelNamesMapping().get(level.upper())
    if log_level is None:
        valid = ", ".join(name for name in logging.getLevelNamesMapping() if name != "NOTSET")
        raise ValueError(f"invalid log level {level!r}; expected one of: {valid}")
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stderr,
        level=log_level,
        force=True,
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.dev.set_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        context_class=dict,
        cache_logger_on_first_use=False,
    )


def get_logger(name: str) -> Any:
    """Return a structlog logger bound to ``name``.

    The return type is intentionally ``Any``: structlog's ``BoundLogger`` is a
    protocol-ish type whose exact runtime class depends on the active
    ``wrapper_class`` configured in ``configure_logging``. Pinning a narrower
    return type would force callers to import structlog internals.
    """
    return structlog.get_logger(name)
