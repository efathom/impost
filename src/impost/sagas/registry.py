"""@compensator decorator + process-global saga registry (impost D1).

Operators register a tool's compensator at module-import time via:

    @compensator(forward=charge_card)
    async def refund_card(args: RefundArgs, ctx: ToolContext) -> RefundResult:
        ...

The registry is process-global — `@compensator` decorators run at module
import time, before any registry instance could exist. Each worker process
imports the operator's tool modules at startup; all workers in a pool see
the same bindings because they import the same code.

This pattern intentionally differs from `ToolRegistry` / `AgentRegistry` /
`LLMProviderRegistry` (class-based, instance-per-process) because saga
bindings are a static property of the operator's code, not a runtime
configuration.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CompensatorBinding:
    """A compensator paired with its forward tool's name.

    Used by D2 (executor records compensations) and D3 (coordinator
    dispatches them in reverse order on run failure).
    """

    forward_name: str
    compensator: Callable[..., Any]


_REGISTRY: dict[str, CompensatorBinding] = {}


def compensator(*, forward: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Decorator: register a function as the compensator for `forward`.

    The `forward` argument should be the forward tool (any framework's
    tool object that exposes either `.name: str` or `.__name__: str`).
    Only `.name` / `.__name__` are read — impost stays framework-agnostic.

    Re-registering the same forward with a different compensator raises
    ValueError. Re-registering with the same compensator is a no-op.
    """

    def deco(fn: Callable[..., Any]) -> Callable[..., Any]:
        forward_name = getattr(forward, "name", None) or getattr(forward, "__name__", None)
        if forward_name is None:
            raise ValueError(
                f"@compensator(forward=...) requires forward to expose `.name` "
                f"or `.__name__`; got {forward!r}"
            )
        binding = CompensatorBinding(forward_name=forward_name, compensator=fn)
        existing = _REGISTRY.get(forward_name)
        if existing is not None and existing.compensator is not fn:
            raise ValueError(
                f"compensator for {forward_name!r} already registered with a different function"
            )
        _REGISTRY[forward_name] = binding
        return fn

    return deco


def lookup_compensator(forward_name: str) -> CompensatorBinding | None:
    """Return the compensator binding for `forward_name`, or None if absent."""
    return _REGISTRY.get(forward_name)


def registered_forwards() -> list[str]:
    """Return sorted forward-tool names that have compensators registered."""
    return sorted(_REGISTRY)


def clear_registry() -> None:
    """Test-only: clear the process-global registry.

    Production code MUST NOT call this — compensators are registered at
    import time and any clear would orphan in-flight saga bindings.
    """
    _REGISTRY.clear()
