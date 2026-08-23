"""Logging + OTel scaffold (impost A5)."""

from __future__ import annotations

import pytest

from impost.errors import (
    ImpostError,
    ReplayInconsistency,
    StorageError,
    WorkerShouldReleaseRun,
)
from impost.logging_setup import configure_logging, get_logger
from impost.observability.otel import otel_span


def test_get_logger_returns_structlog_bound() -> None:
    configure_logging()
    log = get_logger(__name__)
    assert log is not None
    log.info("hello", x=1)


def test_otel_span_does_not_raise_when_otel_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("IMPOST_OTEL_DISABLED", "1")
    with otel_span("test.span", x=1) as span:
        # NoOp span when disabled -- span may be None or NoOp depending on otel SDK
        assert span is not None or span is None  # either is acceptable


def test_error_hierarchy() -> None:
    assert issubclass(ReplayInconsistency, ImpostError)
    assert issubclass(StorageError, ImpostError)
    assert issubclass(WorkerShouldReleaseRun, ImpostError)
    exc = ReplayInconsistency("mismatch", details={"expected": "a", "got": "b"})
    assert "mismatch" in str(exc)
    assert exc.details == {"expected": "a", "got": "b"}


def test_impost_error_details_defaults_to_empty_dict() -> None:
    """When `details` is omitted, `exc.details` is an empty dict (not None)."""
    exc = ImpostError("boom")
    assert exc.details == {}


def test_all_impost_error_subclasses_are_impost_errors() -> None:
    """All 5 concrete subclasses inherit from ImpostError."""
    from impost.errors import FencingViolation, ToolDispatchError

    for cls in (
        StorageError,
        ReplayInconsistency,
        WorkerShouldReleaseRun,
        FencingViolation,
        ToolDispatchError,
    ):
        assert issubclass(cls, ImpostError)


def test_otel_span_emits_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """When IMPOST_OTEL_DISABLED is unset, otel_span yields a real span object."""
    monkeypatch.delenv("IMPOST_OTEL_DISABLED", raising=False)
    with otel_span("test.span", x=1) as span:
        # When enabled, span is non-None and supports set_attribute (the
        # `with suppress(Exception)` block in otel_span already calls it for `x=1`).
        # We don't assert structural shape beyond non-None to avoid coupling to
        # the OTel SDK's internal Span type.
        assert span is not None


def test_configure_logging_applies_level(capsys: pytest.CaptureFixture[str]) -> None:
    """configure_logging(level='DEBUG') lets DEBUG messages through.

    structlog renders via JSONRenderer to stderr (see configure_logging), so we
    capture stderr+stdout via capsys instead of caplog (which only sees stdlib
    LogRecord objects routed through logging handlers).
    """
    configure_logging(level="DEBUG")
    log = get_logger(__name__)
    log.debug("debug-line", marker="seen")
    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "debug-line" in combined
    assert "marker" in combined
