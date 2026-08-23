"""Wire schemas lock the public contract (impost A2)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from impost.wire.api import (
    AgentRegistration,
    Message,
    Run,
    Thread,
)
from impost.wire.events import EventKind, ImpostEvent
from impost.wire.status import RunStatus, is_terminal_status
from impost.wire.tools import ToolError, ToolResult, ToolResultHandle


def test_run_status_terminal_set_is_closed():
    assert is_terminal_status(RunStatus.completed)
    assert is_terminal_status(RunStatus.failed)
    assert is_terminal_status(RunStatus.cancelled)
    assert not is_terminal_status(RunStatus.queued)
    assert not is_terminal_status(RunStatus.running)
    assert not is_terminal_status(RunStatus.requires_action)
    assert not is_terminal_status(RunStatus.cancelling)


def test_tool_result_value_path():
    result = ToolResult(value={"answer": 42})
    assert result.value == {"answer": 42}
    assert result.handle is None
    assert result.error is None


def test_tool_result_handle_path_reserved_for_v2():
    handle = ToolResultHandle(handle_id="h_1", type_hint="pd.DataFrame")
    result = ToolResult(handle=handle)
    assert result.handle is handle
    assert result.value is None


def test_tool_result_error_path():
    error = ToolError(code="timeout", message="tool exceeded 5min", details={"timeout_s": 300})
    result = ToolResult(error=error)
    assert result.error.code == "timeout"


def test_tool_result_at_most_one_branch_set():
    with pytest.raises(ValueError):
        ToolResult(value={"a": 1}, error=ToolError(code="x", message="y"))


def test_impost_event_minimal():
    event = ImpostEvent(
        run_id=str(uuid4()),
        seq=1,
        kind="token",
        payload={"text": "hello"},
        timestamp=datetime.now(tz=UTC),
    )
    assert event.kind == "token"


def test_impost_event_impost_lifecycle_kind():
    event = ImpostEvent(
        run_id=str(uuid4()),
        seq=42,
        kind="checkpoint",
        payload={"after_step_seq": 7, "checkpoint_id": "ck_1"},
        timestamp=datetime.now(tz=UTC),
    )
    assert event.kind == "checkpoint"
    assert event.seq == 42


def test_thread_message_run_serializable():
    thread = Thread(
        id=str(uuid4()),
        agent_id=str(uuid4()),
        user_id="alice",
        principal=None,
        metadata={"channel": "web"},
        created_at=datetime.now(tz=UTC),
    )
    assert thread.model_dump_json()  # round-trippable

    message = Message(
        id=str(uuid4()),
        thread_id=thread.id,
        seq=1,
        role="user",
        content={"text": "hi"},
        created_at=datetime.now(tz=UTC),
    )
    assert message.model_dump_json()

    run = Run(
        id=str(uuid4()),
        thread_id=thread.id,
        agent_id=thread.agent_id,
        agent_version_pin="v1.0.0",
        status=RunStatus.queued,
        input=None,
        result=None,
        error=None,
        last_checkpoint_id=None,
        requires_action=None,
        created_at=datetime.now(tz=UTC),
        started_at=None,
        finished_at=None,
    )
    assert run.model_dump_json()
    restored = Run.model_validate_json(run.model_dump_json())
    assert restored.status is RunStatus.queued


def test_agent_registration_minimal():
    reg = AgentRegistration(
        id=str(uuid4()),
        name="research",
        entry_point="my_pkg.agents:build_research",
        version="v1.0.0",
        config_path=None,
        registered_at=datetime.now(tz=UTC),
    )
    assert reg.entry_point.startswith("my_pkg")


def test_tool_result_zero_branches_rejected():
    with pytest.raises(ValueError):
        ToolResult()


def test_thread_rejects_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Thread(
            id=str(uuid4()),
            agent_id=str(uuid4()),
            user_id=None,
            principal=None,
            metadata={},
            created_at=datetime.now(tz=UTC),
            unexpected_field="x",
        )


def test_message_rejects_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Message(
            id=str(uuid4()),
            thread_id=str(uuid4()),
            seq=1,
            role="user",
            content={"text": "hi"},
            created_at=datetime.now(tz=UTC),
            unexpected_field="x",
        )


def test_run_rejects_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Run(
            id=str(uuid4()),
            thread_id=str(uuid4()),
            agent_id=str(uuid4()),
            agent_version_pin="v1",
            status=RunStatus.queued,
            input=None,
            result=None,
            error=None,
            last_checkpoint_id=None,
            requires_action=None,
            created_at=datetime.now(tz=UTC),
            started_at=None,
            finished_at=None,
            unexpected_field="x",
        )


def test_impost_event_rejects_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ImpostEvent(
            run_id=str(uuid4()),
            seq=1,
            kind="token",
            payload={"x": 1},
            timestamp=datetime.now(tz=UTC),
            unexpected_field="x",
        )


def test_tool_result_rejects_extra_fields():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        ToolResult(value={"a": 1}, unexpected_field="x")


def test_event_kind_literal_covers_every_kind_the_server_emits() -> None:
    """`EventKind` must stay in sync with the kinds impost actually appends.

    The SSE endpoints stream ``evt.kind`` straight from the database without
    ever constructing an ``ImpostEvent``, so nothing at runtime validates that
    an emitted kind is in the Literal. Without this guard the public,
    semver-governed schema and the real stream drift apart silently.
    """
    import ast
    import pathlib
    import typing

    declared = set(typing.get_args(EventKind))
    src_root = pathlib.Path(__file__).resolve().parents[3] / "src" / "impost"

    emitted: set[str] = set()
    for path in src_root.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if name not in {"append_event", "_schedule_append"}:
                continue
            for kw in node.keywords:
                if (
                    kw.arg == "kind"
                    and isinstance(kw.value, ast.Constant)
                    and isinstance(kw.value.value, str)
                ):
                    emitted.add(kw.value.value)

    assert emitted, "scan found no append_event(kind=...) call sites"
    undeclared = emitted - declared
    assert not undeclared, (
        f"event kinds emitted by src/impost but missing from EventKind: {sorted(undeclared)}"
    )
