"""Happy-path integration: storage → runtime container → mediated LLM (impost FIX-10)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from ctxforge.protocols.llm import ChatMessage, ILLMProvider, LLMResponse

from impost.storage.sqlite import SQLiteStorage
from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge import RuntimeSink, build_runtime_container
from tests._helpers import register_worker


@pytest.fixture
async def storage() -> AsyncIterator[SQLiteStorage]:
    s = SQLiteStorage(":memory:")
    await s.initialize()
    try:
        yield s
    finally:
        await s.close()


async def test_runtime_container_routes_llm_calls_through_storage(
    storage: SQLiteStorage,
) -> None:
    """A chat() call through build_runtime_container's mediated provider
    lands a step row + token event in storage."""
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
        input={"input": "hi"},
        idempotency_key=None,
    )
    gen = await register_worker(storage, "w1")
    claimed = await storage.claim_next_queued_run(worker_id="w1", expected_generation=gen)
    assert claimed is not None

    sink = RuntimeSink(
        storage=storage,
        run_id=run_id,
        expected_generation=claimed.fencing_generation,
    )

    # Stub LLM that returns a canned response
    real_llm = MagicMock(spec=ILLMProvider)
    real_llm.name = "stub"

    async def fake_chat(messages: Any, **kwargs: Any) -> LLMResponse:
        return LLMResponse(
            content="hello",
            model="stub",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )

    real_llm.chat = fake_chat

    bridge = build_runtime_container(
        real_llm=real_llm,
        gateway=ToolGateway(default_timeout_s=10.0),
        sink=sink,
        registry=ToolRegistry(),
    )

    # Resolve the mediated provider from the container and call chat()
    mediated = bridge.container.resolve(ILLMProvider)
    result = await mediated.chat([ChatMessage(role="user", content="hi")], model="claude")
    assert result.content == "hello"

    # Verify: storage has a step row + an event
    events = await storage.read_events(run_id=run_id, from_seq=0)
    assert any(e.kind == "token" for e in events)

    # Replay short-circuit: a second chat() with same inputs hits the cache
    call_count = [0]

    async def counted_chat(messages: Any, **kwargs: Any) -> LLMResponse:
        call_count[0] += 1
        return LLMResponse(
            content="hello",
            model="stub",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )

    real_llm.chat = counted_chat

    result2 = await mediated.chat([ChatMessage(role="user", content="hi")], model="claude")
    assert result2.content == "hello"
    assert call_count[0] == 0  # cache hit; real chat not called
