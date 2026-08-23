"""compensate_saga — reverse-order compensation dispatch (impost D3)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Generator
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from impost.coordinator.saga_replay import compensate_saga
from impost.sagas.registry import clear_registry, compensator
from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.wire.tools import ToolError, ToolResult


@pytest.fixture(autouse=True)
def reset_saga_registry() -> Generator[None, None, None]:
    clear_registry()
    yield
    clear_registry()


@pytest.fixture
async def storage_with_saga() -> AsyncIterator[tuple[SQLiteStorage, str, str]]:
    """Provides a storage with a pre-seeded run + saga + 3 pending compensations."""
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    agent_id, thread_id, run_id = str(uuid4()), str(uuid4()), str(uuid4())
    await storage.create_agent(
        id=agent_id, name="x", entry_point="x:x", version="v", config_path=None
    )
    await storage.create_thread(
        id=thread_id, agent_id=agent_id, user_id=None, principal=None, metadata={}
    )
    await storage.create_run(
        id=run_id,
        thread_id=thread_id,
        agent_id=agent_id,
        agent_version_pin="v",
        input=None,
        idempotency_key=None,
    )
    saga = await storage.get_or_create_saga(run_id=run_id)

    # Three pending compensations attached to the saga
    for step_seq in (1, 2, 3):
        await storage.record_compensation(
            saga_id=saga.id,
            step_seq=step_seq,
            compensator="charge_card",  # FORWARD name — what D2's executor writes
            args={"step_seq": step_seq},
        )

    try:
        yield storage, run_id, saga.id
    finally:
        await storage.close()


def _register_refund_card() -> Any:
    """Register ``refund_card`` as the compensator for the forward ``charge_card``.

    In the fixture, the storage is pre-seeded with compensations whose
    ``compensator`` field stores the FORWARD name ("charge_card"). D3 looks
    up the compensator by forward name; this registration matches that.
    """

    class _ForwardStub:
        name = "charge_card"

    @compensator(forward=_ForwardStub())
    async def refund_card(args: Any, ctx: Any = None) -> dict[str, Any]:
        return {"refunded": True}

    return refund_card


async def test_compensate_saga_dispatches_in_reverse_step_seq_order(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """All 3 compensations fire in reverse step_seq (3, 2, 1) order."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    dispatched: list[int] = []

    gateway = MagicMock(spec=ToolGateway)

    async def fake_dispatch(
        *,
        tool_module: str,
        tool_name: str,
        args_json: dict[str, Any],
        capability: str,
        timeout_s: float | None = None,
    ) -> ToolResult:
        dispatched.append(args_json["step_seq"])
        return ToolResult(value={"refunded": True})

    gateway.dispatch = AsyncMock(side_effect=fake_dispatch)

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is True
    assert dispatched == [3, 2, 1]  # reverse step_seq


async def test_compensate_saga_marks_completed_on_success(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"ok": True}))

    await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)

    pending = await storage.list_pending_compensations(saga_id=saga_id)
    assert pending == []  # all marked completed
    # Saga status transitioned to compensated
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensated"


async def test_compensate_saga_continues_on_dispatch_failure(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """A failed compensator does not abort the saga — remaining compensators still run."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    call_count = 0

    async def alternating_dispatch(**kwargs: Any) -> ToolResult:
        nonlocal call_count
        call_count += 1
        # First call (step_seq=3) returns error; others succeed
        if call_count == 1:
            return ToolResult(error=ToolError(code="boom", message="first failed"))
        return ToolResult(value={"ok": True})

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(side_effect=alternating_dispatch)

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is False  # one failure
    assert call_count == 3  # all three were attempted

    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensation_failed"


async def test_compensate_saga_handles_unregistered_compensator(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """If a recorded compensator is missing from the registry, mark failed + continue."""
    storage, run_id, saga_id = storage_with_saga
    # Don't register refund_card — lookup_compensator returns None

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock()

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is False
    gateway.dispatch.assert_not_called()  # never reached dispatch

    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensation_failed"


async def test_compensate_saga_emits_lifecycle_events(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """compensation_started + compensation_completed events land in the event log."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(return_value=ToolResult(value={"ok": True}))

    await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)

    events = await storage.read_events(run_id=run_id, from_seq=0)
    started = [e for e in events if e.kind == "compensation_started"]
    completed = [e for e in events if e.kind == "compensation_completed"]
    assert len(started) == 3
    assert len(completed) == 3


async def test_compensate_saga_with_no_pending_compensations_is_noop_success(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """A saga with no pending compensations (e.g. already compensated) returns True."""
    storage, run_id, saga_id = storage_with_saga
    # Mark all 3 as completed to simulate already-compensated state
    for step_seq in (1, 2, 3):
        await storage.mark_compensation(saga_id=saga_id, step_seq=step_seq, status="completed")

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock()

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is True
    gateway.dispatch.assert_not_called()

    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensated"


async def test_compensation_failed_event_on_returned_error(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """A compensator that returns a ToolError emits compensation_failed with the
    failure mode + step_seq so the failure is visible on the SSE stream."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    async def failing_dispatch(**kwargs: Any) -> ToolResult:
        return ToolResult(error=ToolError(code="boom", message="card declined"))

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(side_effect=failing_dispatch)

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is False

    events = await storage.read_events(run_id=run_id, from_seq=0)
    failed = [e for e in events if e.kind == "compensation_failed"]
    assert len(failed) == 3
    assert all(e.payload_json["reason"] == "returned_error" for e in failed)
    assert {e.payload_json["step_seq"] for e in failed} == {1, 2, 3}
    assert all(e.payload_json["code"] == "boom" for e in failed)


async def test_compensation_failed_event_on_dispatch_exception(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """A compensator whose gateway dispatch raises emits compensation_failed."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    async def raising_dispatch(**kwargs: Any) -> ToolResult:
        raise TimeoutError("subprocess hung")

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(side_effect=raising_dispatch)

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is False

    events = await storage.read_events(run_id=run_id, from_seq=0)
    failed = [e for e in events if e.kind == "compensation_failed"]
    assert len(failed) == 3
    assert all(e.payload_json["reason"] == "dispatch_failed" for e in failed)
    assert all("subprocess hung" in e.payload_json["error"] for e in failed)


async def test_compensation_failed_event_on_unregistered_compensator(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """A missing compensator binding emits compensation_failed with reason
    not_registered and no dispatch."""
    storage, run_id, saga_id = storage_with_saga
    # No refund_card registered — lookup_compensator returns None

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock()

    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert all_ok is False

    events = await storage.read_events(run_id=run_id, from_seq=0)
    failed = [e for e in events if e.kind == "compensation_failed"]
    assert len(failed) == 3
    assert all(e.payload_json["reason"] == "not_registered" for e in failed)
    assert "error" not in failed[0].payload_json


async def test_per_row_retry_only_refires_reset_row(
    storage_with_saga: tuple[SQLiteStorage, str, str],
) -> None:
    """After resetting one failed row, compensate_saga re-fires only that row —
    completed rows are left untouched."""
    storage, run_id, saga_id = storage_with_saga
    _register_refund_card()

    # First pass: every dispatch fails (returned_error).
    async def failing_dispatch(**kwargs: Any) -> ToolResult:
        return ToolResult(error=ToolError(code="boom", message="down"))

    gateway = MagicMock(spec=ToolGateway)
    gateway.dispatch = AsyncMock(side_effect=failing_dispatch)
    await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)

    # Retry a single row (step_seq=3): reset it, then re-run. Only that row
    # is now pending, so only it dispatches.
    await storage.reset_compensation(saga_id=saga_id, step_seq=3)

    dispatched: list[int] = []
    gateway.dispatch = AsyncMock(
        side_effect=lambda **kwargs: (
            dispatched.append(kwargs["args_json"]["step_seq"]) or ToolResult(value={"ok": True})
        )
    )
    all_ok = await compensate_saga(saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway)
    assert dispatched == [3]  # only the reset row re-fired

    # Rows 1 and 2 are still `failed` from the first pass, so the saga is NOT
    # rolled back — the terminal status is derived from what remains on the
    # saga, not from this invocation's outcome. Reporting "compensated" off
    # the one retried row would erase the operator's only signal that
    # rollback is still incomplete.
    assert all_ok is False
    fetched = await storage.get_or_create_saga(run_id=run_id)
    assert fetched.status == "compensation_failed"

    rows = {c.step_seq: c.status for c in await storage.list_compensations(saga_id=saga_id)}
    assert rows == {1: "failed", 2: "failed", 3: "completed"}

    # Retrying the stragglers settles the saga.
    await storage.reset_compensation(saga_id=saga_id, step_seq=1)
    await storage.reset_compensation(saga_id=saga_id, step_seq=2)
    final_ok = await compensate_saga(
        saga_id=saga_id, run_id=run_id, storage=storage, gateway=gateway
    )
    assert final_ok is True
    settled = await storage.get_or_create_saga(run_id=run_id)
    assert settled.status == "compensated"
    assert await storage.list_pending_compensations(saga_id=saga_id) == []
