"""structlog configuration (impost A5)."""

from __future__ import annotations

import logging
import sys
from typing import Any

import structlog


class _DynamicStderrLogger:
    """Print-style logger that resolves ``sys.stderr`` dynamically on each write.

    Avoids pinning a stale ``TextIOWrapper`` reference across stderr redirects
    (e.g. pytest ``capsys`` teardown), and preserves the bound ``name`` so
    ``logger`` is emitted in JSON logs.
    """

    def __init__(self, name: str | None = None) -> None:
        self.name = name

    def msg(self, message: str) -> None:
        print(message, file=sys.stderr, flush=True)  # noqa: T201

    log = debug = info = warn = warning = msg
    fatal = failure = err = error = critical = exception = msg


class _DynamicStderrFactory:
    def __call__(self, *args: Any) -> _DynamicStderrLogger:
        name = str(args[0]) if args else None
        return _DynamicStderrLogger(name=name)


def _add_logger_name(
    logger: Any, _method_name: str, event_dict: structlog.typing.EventDict
) -> structlog.typing.EventDict:
    name = getattr(logger, "name", None)
    if name:
        event_dict.setdefault("logger", name)
    return event_dict


class _DynamicStderrHandler(logging.StreamHandler[Any]):
    """Stdlib StreamHandler that resolves ``sys.stderr`` dynamically on emit."""

    @property
    def stream(self) -> Any:
        return sys.stderr

    @stream.setter
    def stream(self, _value: Any) -> None:
        pass


def configure_logging(level: str = "INFO") -> None:
    """Use this once at process startup.

    Configures structlog + stdlib logging to emit JSON to stderr with
    ISO-8601 timestamps, logger names, formatted exception tracebacks, and
    contextual binding support.
    """
    upper = level.upper()
    log_level = logging.getLevelNamesMapping().get(upper)
    if log_level is None or upper == "NOTSET":
        valid = ", ".join(name for name in logging.getLevelNamesMapping() if name != "NOTSET")
        raise ValueError(f"invalid log level {level!r}; expected one of: {valid}")
    handler = _DynamicStderrHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    logging.basicConfig(
        handlers=[handler],
        level=log_level,
        force=True,
    )
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            _add_logger_name,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.dev.set_exc_info,
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        logger_factory=_DynamicStderrFactory(),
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
