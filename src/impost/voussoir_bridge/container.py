"""build_runtime_container — assembles a voussoir Container for one impost run (impost B7)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any, NamedTuple

from ctxforge.protocols.llm import ILLMProvider
from voussoir.auth.authorizers.allow_all import AllowAllAuthorizer
from voussoir.auth.protocol import Authorizer
from voussoir.container import Container
from voussoir.testing import make_runtime_container

from impost.tools.gateway import ToolGateway
from impost.tools.registry import ToolRegistry
from impost.voussoir_bridge.executor import RuntimeMediatedExecutor
from impost.voussoir_bridge.llm import RuntimeMediatedLLMProvider
from impost.voussoir_bridge.middleware import RuntimeCheckpointMiddleware
from impost.voussoir_bridge.sink import RuntimeSink
from impost.voussoir_bridge.telemetry import RuntimeMediatedTelemetrySink


class RuntimeBridge(NamedTuple):
    """Bundle of impost-side runtime-mediated objects returned by ``build_runtime_container``.

    - ``container`` — the voussoir Container the registered agent factory consumes.
    - ``middleware`` — RuntimeCheckpointMiddleware to append to ``Agent.middleware``.
    - ``telemetry`` — the bound RuntimeMediatedTelemetrySink. Worker must call
      ``await telemetry.drain()`` before storage close so the last batch of
      fire-and-forget appends isn't cancelled.
    """

    container: Container
    middleware: RuntimeCheckpointMiddleware
    telemetry: RuntimeMediatedTelemetrySink


def build_runtime_container(
    *,
    real_llm: ILLMProvider,
    gateway: ToolGateway,
    sink: RuntimeSink,
    registry: ToolRegistry,
    extra_bindings: Mapping[type, Any] | None = None,
    model: str | None = None,
    temperature: float | None = None,
    stop: asyncio.Event | None = None,
) -> RuntimeBridge:
    """Construct a runtime-mediated voussoir Container for one impost run.

    Returns a ``RuntimeBridge`` NamedTuple of ``(container, middleware, telemetry)``.
    The caller appends ``middleware`` to ``Agent.middleware`` before invoking the
    agent so run-lifecycle events land in the impost event log, and ``await
    telemetry.drain()`` after the run completes to flush pending telemetry tasks.

    Built on top of voussoir's ``make_runtime_container`` factory (v1.2.0),
    which pre-binds the minimal defaults (IMemoryStore, ISessionStore,
    KeyProvider, IGuardrailChain) on a fresh Container. impost overrides
    the four protocols a runtime needs to intercept (LLM, executor,
    telemetry; guardrail chain left at voussoir's default) and adds a
    permissive Authorizer so the agent's auth path doesn't fail-closed
    on first run. Callers can override or supplement via ``extra_bindings``.

    ``stop`` — optional worker-shutdown event threaded into the checkpoint
    middleware so SIGTERM triggers one exit-time snapshot (see middleware.py).
    """
    bindings: dict[type, Any] = {
        Authorizer: AllowAllAuthorizer(),
        # Expose the worker's ToolRegistry on the container so registered
        # agent factories can register tool dispatch paths against it before
        # constructing the Agent. Production users populate this via
        # impost.yaml's tools section (ToolRegistry.from_yaml); tests + ad-hoc
        # factories use container.resolve(ToolRegistry).register(...) inside
        # the factory.
        ToolRegistry: registry,
        # Expose RuntimeSink on the container so hosted agents/factories can
        # read ``container.resolve(RuntimeSink).resume_payload`` on HITL resume.
        RuntimeSink: sink,
    }
    if extra_bindings is not None:
        bindings.update(extra_bindings)

    telemetry = RuntimeMediatedTelemetrySink(sink=sink)
    container = make_runtime_container(
        llm=RuntimeMediatedLLMProvider(
            delegate=real_llm,
            sink=sink,
            model=model,
            temperature=temperature,
        ),
        tool_executor=RuntimeMediatedExecutor(
            gateway=gateway,
            sink=sink,
            registry=registry,
        ),
        telemetry_sink=telemetry,
        extra_bindings=bindings,
    )

    middleware = RuntimeCheckpointMiddleware(sink=sink, stop=stop)
    return RuntimeBridge(container=container, middleware=middleware, telemetry=telemetry)
