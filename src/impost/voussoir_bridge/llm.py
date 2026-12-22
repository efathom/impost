"""RuntimeMediatedLLMProvider — replays LLM calls from the step ledger (impost B3)."""

from __future__ import annotations

import contextlib
import dataclasses
from collections.abc import AsyncIterator
from typing import Any

import structlog
from ctxforge.protocols.llm import ChatMessage, ILLMProvider, LLMResponse

from impost.observability.metrics import inc_replay_steps_short_circuited
from impost.voussoir_bridge.sink import RuntimeSink, compute_args_hash

_LOG = structlog.get_logger(__name__)


def _llm_response_from_ledger(output_json: dict[str, Any]) -> LLMResponse:
    """Rebuild an ``LLMResponse`` from a recorded step, tolerating schema drift.

    The ledger is durable and long-lived; ``LLMResponse`` belongs to ctxforge
    and can gain or rename fields across dependency bumps. A bare
    ``LLMResponse(**output_json)`` turns any such change into a ``TypeError``
    on replay — an upgrade would make every historical run permanently
    unreplayable, which defeats the point of persisting them.

    Unknown keys are dropped and missing ones left to their defaults. A field
    that is genuinely required and absent still raises, because inventing a
    value would silently corrupt the replay.
    """
    known = {f.name for f in dataclasses.fields(LLMResponse)}
    unknown = set(output_json) - known
    if unknown:
        _LOG.warning(
            "llm_replay_dropped_unknown_fields",
            fields=sorted(unknown),
            hint="recorded by an older/newer ctxforge LLMResponse schema",
        )
    return LLMResponse(**{k: v for k, v in output_json.items() if k in known})


class RuntimeMediatedLLMProvider:
    """Wraps the real ILLMProvider; checkpoints chat calls; replays from cache.

    Partial-stream failures emit events that survive replay (the failed step
    has no `output_json`, so the replay cache misses and re-streams). Consumers
    must dedupe events by step_id or filter on completed steps.

    ``name`` forwards the delegate's provider name (e.g. ``"anthropic"`` /
    ``"openai"``) so voussoir's ``adapter_for(llm)`` resolves the correct
    tool-calling adapter when the agent loop introspects the resolved
    ``ILLMProvider``. Without forwarding, voussoir sees the wrapper's
    sentinel ``"impost-mediated"`` and raises NotImplementedError — agents
    with tool calls cannot run.
    """

    def __init__(
        self,
        *,
        delegate: ILLMProvider,
        sink: RuntimeSink,
        model: str | None = None,
        temperature: float | None = None,
    ) -> None:
        self._delegate = delegate
        self._sink = sink
        # Per-run overrides (v1.1.0 F4 precedent: run > agent init > container).
        # When set, these win over whatever the agent loop passes to chat/stream.
        self._model = model
        self._temperature = temperature

    @property
    def name(self) -> str:
        """Forward the delegate's provider name for voussoir's adapter dispatch."""
        return str(getattr(self._delegate, "name", "impost-mediated"))

    async def chat(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        temperature: float | None = None,
        functions: list[dict[str, Any]] | None = None,
        **kwargs: Any,
    ) -> LLMResponse:
        """Cache-lookup first, then delegate, then checkpoint."""
        model = self._model if self._model is not None else model
        temperature = self._temperature if self._temperature is not None else temperature
        signature = {
            "messages": [dataclasses.asdict(m) for m in messages],
            "model": model,
            "temperature": temperature,
            "functions": functions,
            "kwargs": kwargs,
        }
        ah = compute_args_hash(signature)

        cached = await self._sink.find_completed_step(kind="llm", args_hash=ah)
        if cached is not None and cached.output_json is not None:
            inc_replay_steps_short_circuited(1)
            return _llm_response_from_ledger(cached.output_json)

        step = await self._sink.start_step(
            kind="llm",
            name=model or "llm",
            args_hash=ah,
            input=signature,
        )
        try:
            response = await self._delegate.chat(
                messages,
                model=model,
                temperature=temperature,
                functions=functions,
                **kwargs,
            )
        except Exception as exc:
            await self._sink.fail_step(
                step_id=step.id,
                error={"type": type(exc).__name__, "message": str(exc)},
            )
            raise
        await self._sink.complete_step(step_id=step.id, output=dataclasses.asdict(response))
        await self._sink.append_event(
            kind="token",
            payload={
                "final_content": response.content,
                "tokens_in": response.input_tokens,
                "tokens_out": response.output_tokens,
            },
        )
        return response

    async def stream(
        self,
        messages: list[ChatMessage],
        *,
        model: str | None = None,
        temperature: float | None = None,
        **kwargs: Any,
    ) -> AsyncIterator[str]:
        """Replay cached chunks or stream-and-checkpoint."""
        # v1: tokens forwarded to event log + checkpoint full content on stream close.
        model = self._model if self._model is not None else model
        temperature = self._temperature if self._temperature is not None else temperature
        ah = compute_args_hash(
            {
                "messages": [dataclasses.asdict(m) for m in messages],
                "model": model,
                "temperature": temperature,
                "kwargs": kwargs,
                "stream": True,
            }
        )
        cached = await self._sink.find_completed_step(kind="llm_stream", args_hash=ah)
        if cached is not None and cached.output_json is not None:
            inc_replay_steps_short_circuited(1)
            for chunk in cached.output_json.get("chunks", []):
                yield chunk
            return

        step = await self._sink.start_step(
            kind="llm_stream",
            name=model or "stream",
            args_hash=ah,
            input={"model": model, "temperature": temperature},
        )
        chunks: list[str] = []
        completed = False
        try:
            async for chunk in self._delegate.stream(
                messages, model=model, temperature=temperature, **kwargs
            ):
                chunks.append(chunk)
                await self._sink.append_event(kind="token", payload={"text": chunk})
                yield chunk
            await self._sink.complete_step(step_id=step.id, output={"chunks": chunks})
            completed = True
        except Exception as exc:
            await self._sink.fail_step(
                step_id=step.id,
                error={"type": type(exc).__name__, "message": str(exc)},
            )
            completed = True
            raise
        finally:
            if not completed:
                # GeneratorExit or CancelledError during early consumer break:
                # mark step failed so it does not stay permanently pending.
                with contextlib.suppress(Exception):
                    await self._sink.fail_step(
                        step_id=step.id,
                        error={"type": "StreamClosedEarly", "message": "LLM stream closed early"},
                    )

    # Pass-through methods voussoir/ctxforge may call (count_tokens, etc.)
    def count_tokens(self, text: str, *, model: str | None = None) -> int:
        if model is not None:
            try:
                result: int = self._delegate.count_tokens(text, model=model)
                return result
            except TypeError:
                pass
        result = self._delegate.count_tokens(text)
        return result
