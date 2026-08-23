"""impost observability -- OTel spans + metrics."""

from __future__ import annotations

from impost.observability.otel import get_tracer, otel_disabled, otel_span

__all__ = ["get_tracer", "otel_disabled", "otel_span"]
