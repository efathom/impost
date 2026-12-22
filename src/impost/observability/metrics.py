"""OTel metrics scaffold -- handles wired in later tranches (impost A5).

Every instrument is ``None`` when OpenTelemetry is unavailable OR when
``IMPOST_OTEL_DISABLED`` is set; the guarded ``inc_*`` / ``record_*`` helpers
at the bottom are the only supported call path, so no call site needs to
branch on that itself.
"""

from __future__ import annotations

from impost.observability.otel import otel_disabled

try:
    from opentelemetry import metrics
except ImportError:  # pragma: no cover
    metrics = None  # type: ignore[assignment]


# Instruments are bound to OpenTelemetry's proxy meter at import time; every
# emission helper checks ``otel_disabled()`` dynamically so toggling
# ``IMPOST_OTEL_DISABLED`` after import behaves identically to ``otel.py``.
_meter = metrics.get_meter("impost") if metrics is not None else None

RUNS_QUEUED = (
    _meter.create_up_down_counter(
        "impost.runs.queued",
        description="Runs currently in the queue awaiting worker pickup.",
    )
    if _meter is not None
    else None
)
RUNS_RUNNING = (
    _meter.create_up_down_counter(
        "impost.runs.running",
        description="Runs currently being executed by a worker.",
    )
    if _meter is not None
    else None
)
RUNS_COMPLETED = (
    _meter.create_counter(
        "impost.runs.completed",
        description="Total runs that reached a terminal state (completed/failed/cancelled).",
    )
    if _meter is not None
    else None
)
RUN_DURATION_MS = (
    _meter.create_histogram(
        "impost.run.duration_ms",
        unit="ms",
        description="End-to-end wall-clock duration per run.",
    )
    if _meter is not None
    else None
)
STEP_DURATION_MS = (
    _meter.create_histogram(
        "impost.step.duration_ms",
        unit="ms",
        description="Duration per replay step (llm/tool/guardrail/delegation/cascade).",
    )
    if _meter is not None
    else None
)
WORKER_HEARTBEAT_LATENCY_MS = (
    _meter.create_histogram(
        "impost.worker.heartbeat_latency_ms",
        unit="ms",
        description="Time since the most recent worker heartbeat per claimed run.",
    )
    if _meter is not None
    else None
)
REPLAY_STEPS_SHORT_CIRCUITED = (
    _meter.create_counter(
        "impost.replay.steps_short_circuited",
        description="Steps satisfied from cached output during replay (no re-execution).",
    )
    if _meter is not None
    else None
)
SAGA_COMPENSATIONS_FIRED = (
    _meter.create_counter(
        "impost.saga.compensations_fired",
        description="Compensation actions executed when a saga rolls back forward steps.",
    )
    if _meter is not None
    else None
)


# Guarded emission helpers. Every metric above is ``None`` when OTel is not
# installed/initialised, and ``otel_disabled()`` is checked dynamically on
# every call so toggling ``IMPOST_OTEL_DISABLED`` takes effect immediately.
def inc_runs_queued(n: int = 1) -> None:
    if not otel_disabled() and RUNS_QUEUED is not None:
        RUNS_QUEUED.add(n)


def inc_runs_running(n: int = 1) -> None:
    if not otel_disabled() and RUNS_RUNNING is not None:
        RUNS_RUNNING.add(n)


def inc_runs_completed(n: int = 1) -> None:
    if not otel_disabled() and RUNS_COMPLETED is not None:
        RUNS_COMPLETED.add(n)


def record_run_duration_ms(ms: float) -> None:
    if not otel_disabled() and RUN_DURATION_MS is not None:
        RUN_DURATION_MS.record(ms)


def record_step_duration_ms(ms: float) -> None:
    if not otel_disabled() and STEP_DURATION_MS is not None:
        STEP_DURATION_MS.record(ms)


def record_worker_heartbeat_latency_ms(ms: float) -> None:
    if not otel_disabled() and WORKER_HEARTBEAT_LATENCY_MS is not None:
        WORKER_HEARTBEAT_LATENCY_MS.record(ms)


def inc_replay_steps_short_circuited(n: int = 1) -> None:
    if not otel_disabled() and REPLAY_STEPS_SHORT_CIRCUITED is not None:
        REPLAY_STEPS_SHORT_CIRCUITED.add(n)


def inc_saga_compensations_fired(n: int = 1) -> None:
    if not otel_disabled() and SAGA_COMPENSATIONS_FIRED is not None:
        SAGA_COMPENSATIONS_FIRED.add(n)
