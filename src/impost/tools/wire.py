"""Internal RPC envelope between worker and tool subprocess (impost B4)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class DispatchRequest(BaseModel):
    """Sent from worker → tool subprocess on stdin."""

    model_config = ConfigDict(extra="forbid")

    tool_module: str
    tool_name: str
    args_json: dict[str, Any]
    capability: str
    timeout_s: float = Field(gt=0.0)
    resume_payload: dict[str, Any] | None = None


class DispatchResponse(BaseModel):
    """Sent from tool subprocess → worker on stdout."""

    model_config = ConfigDict(extra="forbid")

    result: dict[str, Any]  # ToolResult-shaped (see impost.wire.tools)
