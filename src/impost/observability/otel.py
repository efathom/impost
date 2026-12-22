"""OTel span helpers -- falls back to NoOp when disabled (impost A5)."""

from __future__ import annotations

import contextlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

try:
    from opentelemetry import metrics, trace
    from opentelemetry.trace import NoOpTracer
except ImportError:  # pragma: no cover -- opentelemetry is a required dep
    metrics = None  # type: ignore[assignment]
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


def flush_and_shutdown_otel(*, timeout_ms: int = 5000, shutdown: bool = True) -> None:
    """Best-effort flush (+ optional shutdown) of configured global OTel SDK providers.

    Safe to call when OTel is disabled or only proxy/no-op providers are active.
    Pass ``shutdown=False`` from reusable ASGI app lifespans so multiple apps
    in one process do not permanently close the process-wide SDK provider.
    """
    if otel_disabled():
        return
    if trace is not None:
        with contextlib.suppress(Exception):
            tp = trace.get_tracer_provider()
            force_flush = getattr(tp, "force_flush", None)
            if callable(force_flush):
                force_flush(timeout_ms)
            if shutdown:
                shutdown_fn = getattr(tp, "shutdown", None)
                if callable(shutdown_fn):
                    shutdown_fn()
    if metrics is not None:
        with contextlib.suppress(Exception):
            mp = metrics.get_meter_provider()
            force_flush = getattr(mp, "force_flush", None)
            if callable(force_flush):
                force_flush(timeout_ms)
            if shutdown:
                shutdown_fn = getattr(mp, "shutdown", None)
                if callable(shutdown_fn):
                    shutdown_fn()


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
