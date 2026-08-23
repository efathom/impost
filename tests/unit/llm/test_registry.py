"""LLMProviderRegistry — framework-agnostic name -> factory lookup (impost C6)."""

from __future__ import annotations

from pathlib import Path

import pytest

from impost.llm.protocol import ILLMProvider
from impost.llm.registry import LLMProviderRegistry, LLMProviderSpec


class _StubProvider:
    """Anything with `name: str` satisfies impost's ILLMProvider marker."""

    name = "stub"


def _make_stub() -> ILLMProvider:
    return _StubProvider()


def _make_other_stub() -> ILLMProvider:
    return _StubProvider()


def test_llm_provider_spec_rejects_factory_without_colon() -> None:
    with pytest.raises(ValueError, match="factory must be"):
        LLMProviderSpec(name="x", factory="not_a_dotted_path")


def test_llm_provider_spec_requires_factory_field() -> None:
    """Pydantic should reject construction with no factory."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        LLMProviderSpec(name="x")  # missing factory


def test_llm_provider_spec_rejects_extra_fields() -> None:
    """extra='forbid' should reject unknown keys."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        LLMProviderSpec(name="x", factory="m:f", unexpected_field=1)


def test_from_yaml_malformed_entry_raises(tmp_path: Path) -> None:
    """A yaml entry missing required fields should fail at model_validate."""
    from pydantic import ValidationError

    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text(
        "llm_providers:\n  - name: missing_factory\n"  # no factory:
    )
    with pytest.raises(ValidationError):
        LLMProviderRegistry.from_yaml(yaml_path)


def test_register_and_lookup_roundtrip() -> None:
    registry = LLMProviderRegistry()
    registry.register(name="stub", factory=_make_stub)

    provider = registry.lookup("stub")
    assert provider.name == "stub"


def test_lookup_unknown_raises_lookup_error() -> None:
    registry = LLMProviderRegistry()
    registry.register(name="alpha", factory=_make_stub)
    with pytest.raises(LookupError, match="not registered"):
        registry.lookup("missing")


def test_re_register_different_factory_raises() -> None:
    registry = LLMProviderRegistry()
    registry.register(name="stub", factory=_make_stub)
    with pytest.raises(ValueError, match="already registered"):
        registry.register(name="stub", factory=_make_other_stub)


def test_re_register_same_factory_is_idempotent() -> None:
    registry = LLMProviderRegistry()
    registry.register(name="stub", factory=_make_stub)
    registry.register(name="stub", factory=_make_stub)  # no raise
    assert "stub" in registry


def test_from_yaml_loads_providers(tmp_path: Path) -> None:
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text(
        "llm_providers:\n  - name: stub\n    factory: 'tests.unit.llm.test_registry:_make_stub'\n"
    )
    registry = LLMProviderRegistry.from_yaml(yaml_path)
    assert "stub" in registry
    provider = registry.lookup("stub")
    assert provider.name == "stub"


def test_from_yaml_with_no_providers_section_is_empty(tmp_path: Path) -> None:
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text("agents: []\n")
    registry = LLMProviderRegistry.from_yaml(yaml_path)
    assert registry.names() == []


def test_from_yaml_empty_file_is_empty(tmp_path: Path) -> None:
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text("")
    registry = LLMProviderRegistry.from_yaml(yaml_path)
    assert registry.names() == []


def test_names_returns_sorted_list() -> None:
    registry = LLMProviderRegistry()
    registry.register(name="zeta", factory=_make_stub)
    registry.register(name="alpha", factory=_make_stub)
    registry.register(name="beta", factory=_make_stub)
    assert registry.names() == ["alpha", "beta", "zeta"]


def test_protocol_is_runtime_checkable() -> None:
    class Compliant:
        name = "compliant"

    assert isinstance(Compliant(), ILLMProvider)
