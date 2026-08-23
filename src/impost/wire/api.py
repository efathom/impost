"""REST API request/response models (impost A2)."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from impost.wire.status import RunStatus


class AgentRegistration(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    name: str
    entry_point: str = Field(description="module:factory_fn dotted path")
    version: str = Field(description="operator-supplied opaque version string")
    config_path: str | None = None
    registered_at: datetime


class Thread(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    agent_id: str
    user_id: str | None = None
    principal: dict[str, Any] | None = None
    metadata: dict[str, Any] = {}
    created_at: datetime


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    thread_id: str
    seq: int
    role: str
    content: dict[str, Any]
    created_at: datetime


class RequiresAction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interrupt_id: str
    kind: str
    payload: dict[str, Any]


class Run(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    thread_id: str
    agent_id: str
    agent_version_pin: str
    status: RunStatus
    input: dict[str, Any] | None
    result: dict[str, Any] | None
    error: dict[str, Any] | None
    last_checkpoint_id: str | None
    requires_action: RequiresAction | None
    model: str | None = None
    temperature: float | None = None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class CreateThreadRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent_id: str
    user_id: str | None = None
    principal: dict[str, Any] | None = None
    metadata: dict[str, Any] = {}


class CreateMessageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: str = "user"
    content: dict[str, Any]


class CreateRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input: dict[str, Any] | None = None
    model: str | None = None
    temperature: float | None = None
    idempotency_key: str | None = None


class SubmitToolOutputRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interrupt_id: str
    output: dict[str, Any]


class ReplayFromCheckpointRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    from_checkpoint_id: str


class Checkpoint(BaseModel):
    """Wire form of a checkpoint row (impost E7).

    The storage row uses ``snapshot_json`` for the JSON-encoded snapshot
    (SQLAlchemy reserved-name workaround); the wire form renames it back
    to ``snapshot`` for the public API — same boundary rule as Run /
    Message.
    """

    model_config = ConfigDict(extra="forbid")

    id: str
    run_id: str
    after_step_seq: int
    snapshot: dict[str, Any]
    created_at: datetime


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict[str, Any] = {}


class ErrorResponse(BaseModel):
    error: ErrorBody
