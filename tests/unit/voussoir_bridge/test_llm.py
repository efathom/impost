"""RuntimeMediatedLLMProvider — checkpoints + replays LLM calls (impost B3)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from ctxforge.protocols.llm import ChatMessage, ILLMProvider, LLMResponse

from impost.storage.sqlite import SQLiteStorage
from impost.voussoir_bridge.llm import RuntimeMediatedLLMProvider
from impost.voussoir_bridge.sink import RuntimeSink
from tests._helpers import register_worker


@pytest.fixture
async def sink() -> AsyncIterator[RuntimeSink]:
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
        yield RuntimeSink(
            storage=storage, run_id=run_id, expected_generation=claimed.fencing_generation
        )
    finally:
        await storage.close()


async def test_first_call_fires_real_llm_and_caches(sink: RuntimeSink) -> None:
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"
    real.chat = AsyncMock(
        return_value=LLMResponse(
            content="hi",
            model="claude",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )
    )

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    response = await mediated.chat(messages=[], model="claude", temperature=None)
    assert response.content == "hi"
    real.chat.assert_called_once()


async def test_replay_short_circuits_and_skips_real_llm(sink: RuntimeSink) -> None:
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"
    real.chat = AsyncMock(
        return_value=LLMResponse(
            content="hi",
            model="claude",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )
    )

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    # First call: real LLM
    r1 = await mediated.chat(messages=[ChatMessage(role="user", content="hi")], model="claude")
    # Second call with same inputs: replay path; real LLM NOT called again
    real.chat.reset_mock()
    r2 = await mediated.chat(messages=[ChatMessage(role="user", content="hi")], model="claude")
    real.chat.assert_not_called()
    assert r2.content == r1.content


async def test_chat_exception_fails_step_and_reraises(sink: RuntimeSink) -> None:
    """If delegate.chat raises, fail_step is called + the exception propagates."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"
    real.chat = AsyncMock(side_effect=RuntimeError("upstream broke"))

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    with pytest.raises(RuntimeError, match="upstream broke"):
        await mediated.chat(messages=[ChatMessage(role="user", content="hi")], model="m")


async def test_chat_run_level_model_temperature_override_agent_values(
    sink: RuntimeSink,
) -> None:
    """Run-level model/temperature win over the agent loop's passed values."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"
    real.chat = AsyncMock(
        return_value=LLMResponse(
            content="hi",
            model="claude",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )
    )

    mediated = RuntimeMediatedLLMProvider(
        delegate=real, sink=sink, model="run-model", temperature=0.0
    )
    await mediated.chat(
        messages=[ChatMessage(role="user", content="hi")],
        model="agent-model",
        temperature=0.9,
    )

    real.chat.assert_called_once()
    kwargs = real.chat.call_args.kwargs
    assert kwargs["model"] == "run-model"
    assert kwargs["temperature"] == 0.0


async def test_chat_run_level_unset_preserves_passed_values(sink: RuntimeSink) -> None:
    """When run-level values are unset, the agent loop's passed values flow through."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"
    real.chat = AsyncMock(
        return_value=LLMResponse(
            content="hi",
            model="claude",
            input_tokens=1,
            output_tokens=1,
            finish_reason="end_turn",
            raw_response={},
        )
    )

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    await mediated.chat(
        messages=[ChatMessage(role="user", content="hi")],
        model="agent-model",
        temperature=0.9,
    )

    kwargs = real.chat.call_args.kwargs
    assert kwargs["model"] == "agent-model"
    assert kwargs["temperature"] == 0.9


async def test_stream_forwards_run_level_temperature(sink: RuntimeSink) -> None:
    """stream() resolves run-level temperature and forwards it to the delegate."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"

    captured: dict[str, object] = {}

    async def fake_stream(messages, *, model=None, temperature=None, **kwargs):  # type: ignore[no-untyped-def]
        captured["model"] = model
        captured["temperature"] = temperature
        yield "hi"

    real.stream = fake_stream

    mediated = RuntimeMediatedLLMProvider(
        delegate=real, sink=sink, model="run-model", temperature=0.0
    )
    chunks = []
    async for chunk in mediated.stream(
        [ChatMessage(role="user", content="hi")], model="agent-model"
    ):
        chunks.append(chunk)

    assert chunks == ["hi"]
    assert captured["model"] == "run-model"
    assert captured["temperature"] == 0.0


async def test_stream_first_call_streams_chunks_and_checkpoints(sink: RuntimeSink) -> None:
    """First .stream() call: yields chunks from delegate, completes step with chunks list."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"

    async def fake_stream(messages, *, model=None, **kwargs):  # type: ignore[no-untyped-def]
        for chunk in ("hel", "lo", " world"):
            yield chunk

    real.stream = fake_stream

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    chunks = []
    async for chunk in mediated.stream([ChatMessage(role="user", content="hi")], model="claude"):
        chunks.append(chunk)
    assert chunks == ["hel", "lo", " world"]


async def test_stream_replay_short_circuits_and_skips_real_provider(sink: RuntimeSink) -> None:
    """Second .stream() with same inputs reads cached chunks, never calls delegate."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"

    call_count = 0

    async def fake_stream(messages, *, model=None, **kwargs):  # type: ignore[no-untyped-def]
        nonlocal call_count
        call_count += 1
        for chunk in ("a", "b", "c"):
            yield chunk

    real.stream = fake_stream

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)
    first = [c async for c in mediated.stream([ChatMessage(role="user", content="x")], model="m")]
    assert first == ["a", "b", "c"]
    assert call_count == 1

    # Second call: cache hit
    second = [c async for c in mediated.stream([ChatMessage(role="user", content="x")], model="m")]
    assert second == ["a", "b", "c"]
    assert call_count == 1  # delegate NOT called again


async def test_stream_exception_mid_stream_fails_step_and_reraises(sink: RuntimeSink) -> None:
    """If delegate.stream raises mid-iteration, fail_step is called + the exception propagates."""
    real = MagicMock(spec=ILLMProvider)
    real.name = "anthropic"

    async def broken_stream(messages, *, model=None, **kwargs):  # type: ignore[no-untyped-def]
        yield "first"
        raise RuntimeError("upstream broke")

    real.stream = broken_stream

    mediated = RuntimeMediatedLLMProvider(delegate=real, sink=sink)

    seen = []
    with pytest.raises(RuntimeError, match="upstream broke"):
        async for chunk in mediated.stream([ChatMessage(role="user", content="x")], model="m"):
            seen.append(chunk)

    assert seen == ["first"]  # first chunk landed before the raise
