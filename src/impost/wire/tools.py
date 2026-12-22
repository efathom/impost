"""Tool RPC envelope schemas. Handle[T] slot reserved for v2 (impost A2)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, model_validator


class ToolError(BaseModel):
    """Structured tool failure (subprocess RPC envelope)."""

    model_config = ConfigDict(extra="forbid")

    code: str
    message: str
    details: dict[str, Any] = {}


class ToolResultHandle(BaseModel):
    """Reserved v2 slot for CaveAgent-style object handles.

    v1 NEVER constructs this; v1 readers must accept + pass through. The
    Handle path lets a tool return an opaque object reference so a later
    tool can manipulate the same object without re-serializing through JSON.
    """

    model_config = ConfigDict(extra="forbid")

    handle_id: str
    type_hint: str
    schema_ref: str | None = None


class ToolInterrupt(BaseModel):
    """Structured HITL interrupt raised inside a tool subprocess.

    Carries framework-agnostic interrupt metadata across the subprocess boundary
    so the worker's bridge can re-raise the framework's ``InterruptRequest`` and
    pause the run in ``requires_action``.
    """

    model_config = ConfigDict(extra="forbid")

    kind: str
    payload: dict[str, Any] = {}


class ToolResult(BaseModel):
    """Tool RPC result envelope. Exactly one of value/handle/error/interrupt is set."""

    model_config = ConfigDict(extra="forbid")

    value: dict[str, Any] | None = None
    handle: ToolResultHandle | None = None
    error: ToolError | None = None
    interrupt: ToolInterrupt | None = None

    @model_validator(mode="after")
    def exactly_one_branch(self) -> ToolResult:
        set_count = sum(
            1 for x in (self.value, self.handle, self.error, self.interrupt) if x is not None
        )
        if set_count != 1:
            raise ValueError(
                "ToolResult must have exactly one of value/handle/error/interrupt set; "
                f"got {set_count}"
            )
        return self
