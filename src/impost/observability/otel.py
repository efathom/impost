"""OTel span helpers -- falls back to NoOp when disabled (impost A5)."""

from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

try:
    from opentelemetry import trace
    from opentelemetry.trace import NoOpTracer
except ImportError:  # pragma: no cover -- opentelemetry is a required dep
    trace = None  # type: ignore[assignment]
    NoOpTracer = None  # type: ignore[assignment, misc]


_CACHED_NOOP_TRACER = NoOpTracer() if NoOpTracer is not None else None


def otel_disabled() -> bool:
    """Use this to check whether OTel emission should NoOp.

    Set IMPOST_OTEL_DISABLED to ``1`` or ``true`` (case-insensitive, whitespace-
    tolerant) in the environment to suppress span + metric emission -- useful
    in tests + offline dev.
    """
    return os.environ.get("IMPOST_OTEL_DISABLED", "").strip().lower() in {"1", "true"}


def get_tracer(name: str = "impost") -> Any:
    if otel_disabled() or trace is None:
        return _CACHED_NOOP_TRACER
    return trace.get_tracer(name)


@contextmanager
def otel_span(name: str, **attributes: Any) -> Iterator[Any]:
    tracer = get_tracer()
    if tracer is None:
        yield None
        return
    with tracer.start_as_current_span(name) as span:
        for k, v in attributes.items():
            # NoOp spans may raise on set_attribute -- suppress to keep callers safe.
            with contextlib.suppress(Exception):
                span.set_attribute(k, v)
        yield span
