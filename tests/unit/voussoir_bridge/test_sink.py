"""RuntimeSink — single writer for bridge components (impost B2)."""

from __future__ import annotations

import hashlib
import json
from uuid import uuid4

import pytest

from impost.errors import ReplayInconsistency
from impost.storage.sqlite import SQLiteStorage
from impost.voussoir_bridge.sink import RuntimeSink, compute_args_hash
from tests._helpers import register_worker


@pytest.fixture
async def sink_factory():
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
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None
    try:
        yield lambda: RuntimeSink(
            storage=storage,
            run_id=run_id,
            expected_generation=claimed.fencing_generation,
        )
    finally:
        await storage.close()


async def test_step_write_and_replay_short_circuit(sink_factory):
    sink = sink_factory()
    args_hash = hashlib.sha256(json.dumps({"x": 1}).encode()).hexdigest()

    cached = await sink.find_completed_step(kind="llm", args_hash=args_hash)
    assert cached is None

    step = await sink.start_step(kind="llm", name="claude", args_hash=args_hash, input={"x": 1})
    await sink.complete_step(step_id=step.id, output={"content": "hi"})

    cached2 = await sink.find_completed_step(kind="llm", args_hash=args_hash)
    assert cached2 is not None
    assert cached2.output_json == {"content": "hi"}


async def test_event_append_increments_seq(sink_factory):
    sink = sink_factory()
    e1 = await sink.append_event(kind="token", payload={"text": "h"})
    e2 = await sink.append_event(kind="token", payload={"text": "i"})
    assert e2.seq == e1.seq + 1


async def test_idempotency_cache_roundtrip(sink_factory):
    sink = sink_factory()
    key = "run-1:step-1:abc"
    missing = await sink.get_cached_tool_invocation(idempotency_key=key, args_hash="abc")
    assert missing is None
    await sink.record_tool_invocation(
        idempotency_key=key,
        step_seq=1,
        tool_name="search",
        args_hash="abc",
        result={"answer": 42},
    )
    cached = await sink.get_cached_tool_invocation(idempotency_key=key, args_hash="abc")
    assert cached == {"answer": 42}


async def test_replay_drift_raises_on_completed_step_hash_divergence(sink_factory):
    """A resumed run whose recomputed hash diverges from the recorded completed
    step at the replay position fails loudly instead of re-executing."""
    sink = sink_factory()
    recorded_hash = hashlib.sha256(json.dumps({"m": "a"}).encode()).hexdigest()
    drifted_hash = hashlib.sha256(json.dumps({"m": "b"}).encode()).hexdigest()

    step = await sink.start_step(
        kind="llm", name="claude", args_hash=recorded_hash, input={"m": "a"}
    )
    await sink.complete_step(step_id=step.id, output={"content": "hi"})

    # Position 1 already has a completed step recorded with a different hash.
    with pytest.raises(ReplayInconsistency):
        await sink.find_completed_step(kind="llm", args_hash=drifted_hash)


async def test_replay_drift_allows_pending_step_reexecution(sink_factory):
    """A pending (crashed mid-step) row is a legitimate re-execution target, not
    drift — this is the crash-resume path."""
    sink = sink_factory()
    recorded_hash = hashlib.sha256(json.dumps({"m": "a"}).encode()).hexdigest()

    # A completed step at position 1, then a pending step at position 2.
    s1 = await sink.start_step(kind="llm", name="llm1", args_hash=recorded_hash, input={"m": "a"})
    await sink.complete_step(step_id=s1.id, output={"content": "hi"})
    await sink.start_step(kind="tool", name="tool", args_hash=recorded_hash, input={"m": "a"})

    # First call replays against the completed step (hit, position 1).
    cached = await sink.find_completed_step(kind="llm", args_hash=recorded_hash)
    assert cached is not None

    # Second call is a tool that was pending → no drift, re-execute allowed.
    missing = await sink.get_cached_tool_invocation(
        idempotency_key=f"run:{recorded_hash}", args_hash=recorded_hash
    )
    assert missing is None


async def test_replay_drift_allows_forward_progress(sink_factory):
    """A miss past the initially-completed count is forward progress, not drift
    (positions beyond the completed window never raise)."""
    sink = sink_factory()
    h1 = hashlib.sha256(json.dumps({"m": "a"}).encode()).hexdigest()
    h2 = hashlib.sha256(json.dumps({"m": "b"}).encode()).hexdigest()

    s1 = await sink.start_step(kind="llm", name="llm1", args_hash=h1, input={"m": "a"})
    await sink.complete_step(step_id=s1.id, output={"content": "hi"})

    # Replay the completed step as a hit, then a genuinely new step.
    cached = await sink.find_completed_step(kind="llm", args_hash=h1)
    assert cached is not None

    missing = await sink.find_completed_step(kind="llm", args_hash=h2)
    assert missing is None


def test_compute_args_hash_default_preserves_list_order() -> None:
    """Backward-compat: the default hash keeps list element order, so existing
    recorded hashes are unchanged by the canonicalizer."""
    h1 = compute_args_hash({"tags": ["a", "b"]})
    h2 = compute_args_hash({"tags": ["b", "a"]})
    assert h1 != h2


def test_compute_args_hash_canonicalizes_scalar_lists() -> None:
    """Opt-in canonicalization treats unordered scalar lists as order-insensitive."""
    h1 = compute_args_hash({"tags": ["alpha", "beta", "gamma"]}, canonicalize_scalar_lists=True)
    h2 = compute_args_hash({"tags": ["gamma", "alpha", "beta"]}, canonicalize_scalar_lists=True)
    assert h1 == h2


def test_compute_args_hash_preserves_message_order_when_canonicalizing() -> None:
    """Message lists (lists of dicts) must NOT be reordered by the canonicalizer
    — chat history order is semantically meaningful."""
    messages = [
        {"role": "user", "content": "hi"},
        {"role": "assistant", "content": "hello"},
    ]
    h1 = compute_args_hash({"messages": messages}, canonicalize_scalar_lists=True)
    h2 = compute_args_hash({"messages": list(reversed(messages))}, canonicalize_scalar_lists=True)
    assert h1 != h2
