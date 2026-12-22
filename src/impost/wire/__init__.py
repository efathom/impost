"""impost wire schemas — REST API + SSE + tool RPC."""

from __future__ import annotations

from impost.wire.api import (
    AgentRegistration,
    CreateMessageRequest,
    CreateRunRequest,
    CreateThreadRequest,
    ErrorBody,
    ErrorResponse,
    Message,
    ReplayFromCheckpointRequest,
    RequiresAction,
    Run,
    SubmitToolOutputRequest,
    Thread,
)
from impost.wire.events import EventKind, ImpostEvent
from impost.wire.status import RunStatus, is_terminal_status
from impost.wire.tools import ToolError, ToolInterrupt, ToolResult, ToolResultHandle

__all__ = [
    "AgentRegistration",
    "CreateMessageRequest",
    "CreateRunRequest",
    "CreateThreadRequest",
    "ErrorBody",
    "ErrorResponse",
    "EventKind",
    "ImpostEvent",
    "Message",
    "ReplayFromCheckpointRequest",
    "RequiresAction",
    "Run",
    "RunStatus",
    "SubmitToolOutputRequest",
    "Thread",
    "ToolError",
    "ToolInterrupt",
    "ToolResult",
    "ToolResultHandle",
    "is_terminal_status",
]
