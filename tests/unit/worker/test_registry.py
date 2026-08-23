"""AgentRegistry — YAML loader + lookup (impost C2)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from impost.worker.registry import AgentRegistry, AgentSpec


def test_agent_spec_rejects_entry_point_without_colon() -> None:
    """Entry-point format guard: 'module:factory' required."""
    with pytest.raises(ValueError, match="entry_point must be"):
        AgentSpec(
            id="a1",
            name="research",
            entry_point="my_pkg.agents",
            version="v1",
            llm_provider="default",
        )


def test_agent_spec_requires_llm_provider() -> None:
    """Every registered agent must declare which LLM provider it routes to."""
    with pytest.raises(ValidationError, match="llm_provider"):
        AgentSpec(  # type: ignore[call-arg]
            id="a1",
            name="research",
            entry_point="my_pkg.agents:build",
            version="v1",
        )


def test_registry_resolves_entry_point_from_yaml(tmp_path: Path) -> None:
    """Load a YAML with one agent whose entry-point points at a real importable target."""
    yaml_path = tmp_path / "impost.yaml"
    # Use impost.errors:ImpostError as a known-importable target — it doesn't matter
    # that it's not actually an agent factory; the registry just stores the resolved object.
    yaml_path.write_text(
        "agents:\n"
        "  - id: a1\n"
        "    name: research\n"
        "    entry_point: 'impost.errors:ImpostError'\n"
        "    version: v1\n"
        "    llm_provider: default\n"
    )
    registry = AgentRegistry.from_yaml(yaml_path)

    loaded = registry.lookup("research", "v1")
    assert loaded.spec.name == "research"
    assert loaded.spec.version == "v1"
    assert loaded.spec.llm_provider == "default"
    # factory IS the resolved attribute — verify identity
    from impost.errors import ImpostError

    assert loaded.factory is ImpostError


def test_registry_lookup_unknown_raises_lookup_error(tmp_path: Path) -> None:
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text(
        "agents:\n"
        "  - id: a1\n"
        "    name: research\n"
        "    entry_point: 'impost.errors:ImpostError'\n"
        "    version: v1\n"
        "    llm_provider: default\n"
    )
    registry = AgentRegistry.from_yaml(yaml_path)

    with pytest.raises(LookupError, match="not registered"):
        registry.lookup("research", "v2")


def test_registry_names_dedupes_across_versions(tmp_path: Path) -> None:
    """names() returns each distinct agent name once, sorted."""
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text(
        "agents:\n"
        "  - id: a1\n"
        "    name: research\n"
        "    entry_point: 'impost.errors:ImpostError'\n"
        "    version: v1\n"
        "    llm_provider: default\n"
        "  - id: a2\n"
        "    name: research\n"
        "    entry_point: 'impost.errors:StorageError'\n"
        "    version: v2\n"
        "    llm_provider: default\n"
        "  - id: a3\n"
        "    name: planner\n"
        "    entry_point: 'impost.errors:ImpostError'\n"
        "    version: v1\n"
        "    llm_provider: default\n"
    )
    registry = AgentRegistry.from_yaml(yaml_path)
    assert registry.names() == ["planner", "research"]


def test_registry_handles_empty_yaml(tmp_path: Path) -> None:
    """Empty YAML or missing 'agents:' key yields an empty registry."""
    yaml_path = tmp_path / "impost.yaml"
    yaml_path.write_text("")
    registry = AgentRegistry.from_yaml(yaml_path)
    assert registry.names() == []


def test_registry_register_programmatically() -> None:
    """`register(spec, factory)` adds an agent without a YAML file."""
    from impost.errors import ImpostError

    registry = AgentRegistry()
    spec = AgentSpec(
        id="a1",
        name="research",
        entry_point="impost.errors:ImpostError",
        version="v1",
        llm_provider="default",
    )
    registry.register(spec, ImpostError)
    loaded = registry.lookup("research", "v1")
    assert loaded.spec is spec
    assert loaded.factory is ImpostError
    assert ("research", "v1") in registry


def test_registry_register_idempotent_same_factory() -> None:
    """Re-registering with the same factory is a no-op (no raise)."""
    from impost.errors import ImpostError

    registry = AgentRegistry()
    spec = AgentSpec(
        id="a1",
        name="research",
        entry_point="impost.errors:ImpostError",
        version="v1",
        llm_provider="default",
    )
    registry.register(spec, ImpostError)
    registry.register(spec, ImpostError)  # no raise
    assert ("research", "v1") in registry


def test_registry_register_different_factory_raises() -> None:
    """Re-registering the same (name, version) with a different factory raises."""
    from impost.errors import ImpostError, StorageError

    registry = AgentRegistry()
    spec = AgentSpec(
        id="a1",
        name="research",
        entry_point="impost.errors:ImpostError",
        version="v1",
        llm_provider="default",
    )
    registry.register(spec, ImpostError)
    with pytest.raises(ValueError, match="already registered"):
        registry.register(spec, StorageError)
