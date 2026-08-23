"""@compensator decorator + saga registry (impost D1)."""

from __future__ import annotations

from collections.abc import Generator

import pytest

from impost.sagas import (
    CompensatorBinding,
    clear_registry,
    compensator,
    lookup_compensator,
    registered_forwards,
)


@pytest.fixture(autouse=True)
def reset_registry() -> Generator[None, None, None]:
    """Each test starts with a clean registry — module-global state would
    otherwise leak across tests."""
    clear_registry()
    yield
    clear_registry()


def test_lookup_returns_none_when_unregistered() -> None:
    assert lookup_compensator("never_registered") is None


def test_decorator_registers_by_forward_name_attribute() -> None:
    """`forward` exposing `.name` (framework tool style) registers by .name."""

    class FakeTool:
        name = "charge_card"

    @compensator(forward=FakeTool())
    async def refund_card(args, ctx=None):
        return {"refunded": True}

    binding = lookup_compensator("charge_card")
    assert binding is not None
    assert binding.forward_name == "charge_card"
    assert binding.compensator is refund_card


def test_decorator_falls_back_to_dunder_name() -> None:
    """`forward` without `.name` falls back to `.__name__` (raw function)."""

    async def charge_card(args, ctx=None):
        return {"charged": True}

    @compensator(forward=charge_card)
    async def refund_card(args, ctx=None):
        return {"refunded": True}

    binding = lookup_compensator("charge_card")
    assert binding is not None
    assert binding.forward_name == "charge_card"
    assert binding.compensator is refund_card


def test_decorator_returns_the_original_function() -> None:
    """`@compensator` is a transparent decorator — returned fn IS the wrapped fn."""

    async def charge_card(args, ctx=None): ...

    @compensator(forward=charge_card)
    async def refund_card(args, ctx=None):
        return "ok"

    # The decorator returns the underlying function unchanged
    assert callable(refund_card)
    assert refund_card.__name__ == "refund_card"


def test_decorator_rejects_forward_without_name_or_dunder_name() -> None:
    """A `forward` value with neither `.name` nor `.__name__` raises ValueError."""

    class Anonymous:
        pass

    with pytest.raises(ValueError, match="requires forward to expose"):

        @compensator(forward=Anonymous())
        async def comp(args, ctx=None):
            return {}


def test_re_register_identical_is_idempotent() -> None:
    """Re-decorating with the same fn (e.g. module reload in REPL) is a no-op."""

    async def charge_card(args, ctx=None): ...

    @compensator(forward=charge_card)
    async def refund_card(args, ctx=None):
        return "v1"

    # Manually re-register with the SAME function — must not raise
    decorator = compensator(forward=charge_card)
    decorator(refund_card)

    binding = lookup_compensator("charge_card")
    assert binding is not None
    assert binding.compensator is refund_card


def test_re_register_different_function_raises() -> None:
    """A different compensator for the same forward raises ValueError."""

    async def charge_card(args, ctx=None): ...

    @compensator(forward=charge_card)
    async def refund_card_v1(args, ctx=None):
        return "v1"

    with pytest.raises(ValueError, match="already registered"):

        @compensator(forward=charge_card)
        async def refund_card_v2(args, ctx=None):
            return "v2"


def test_registered_forwards_returns_sorted_names() -> None:
    """`registered_forwards()` returns a sorted list of all forward names."""

    async def alpha(args, ctx=None): ...
    async def gamma(args, ctx=None): ...
    async def beta(args, ctx=None): ...

    @compensator(forward=gamma)
    async def comp_gamma(args, ctx=None): ...

    @compensator(forward=alpha)
    async def comp_alpha(args, ctx=None): ...

    @compensator(forward=beta)
    async def comp_beta(args, ctx=None): ...

    assert registered_forwards() == ["alpha", "beta", "gamma"]


def test_clear_registry_resets_to_empty() -> None:
    async def x(args, ctx=None): ...

    @compensator(forward=x)
    async def comp_x(args, ctx=None): ...

    assert lookup_compensator("x") is not None
    clear_registry()
    assert lookup_compensator("x") is None
    assert registered_forwards() == []


def test_compensator_binding_is_frozen() -> None:
    """CompensatorBinding is immutable (frozen=True)."""

    async def fn(args, ctx=None): ...

    binding = CompensatorBinding(forward_name="x", compensator=fn)
    # FrozenInstanceError is a subclass of AttributeError; matching the parent
    # avoids ruff B017 (blind Exception) while remaining accurate.
    with pytest.raises(AttributeError):
        binding.forward_name = "y"  # type: ignore[misc]
