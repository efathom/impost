"""ImpostEvent — wire form for the SSE event stream (impost A2)."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

EventKind = Literal[
    # voussoir AgentEvent kinds
    "token",
    "tool_started",
    "tool_finished",
    "delegation_started",
    "delegation_finished",
    "cascade_passed",
    "cascade_failed",
    "done",
    # impost lifecycle kinds
    "checkpoint",
    "requires_action",
    "interrupt_resumed",
    "saga_started",
    "compensation_started",
    "compensation_completed",
    "compensation_failed",
    "worker_claimed",
    "worker_released",
    "run_failed",
    "policy_denied",
    # voussoir telemetry kind (forwarded by RuntimeMediatedTelemetrySink)
    # Note: `record_step` is a no-op — middleware.after_step emits the
    # equivalent data as `checkpoint`; emitting both would double up.
    "llm_call",
]


class ImpostEvent(BaseModel):
    """Single event in a run's append-only event log + SSE stream."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    seq: int
    kind: EventKind
    payload: dict[str, Any]
    timestamp: datetime
