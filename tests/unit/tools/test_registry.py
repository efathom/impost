"""ToolRegistry — framework-agnostic dispatch-path lookup (impost B5 refactor)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from impost.errors import ToolDispatchError
from impost.tools.registry import ToolDispatchSpec, ToolRegistry


def test_register_and_lookup_roundtrip() -> None:
    registry = ToolRegistry()
    spec = registry.register(name="echo", module="my_pkg.tools", attr="echo_fn")
    assert spec == ToolDispatchSpec(name="echo", module="my_pkg.tools", attr="echo_fn")

    looked_up = registry.lookup("echo")
    assert looked_up.module == "my_pkg.tools"
    assert looked_up.attr == "echo_fn"


def test_from_yaml_loads_tools_section(tmp_path: Path) -> None:
    cfg = tmp_path / "impost.yaml"
    cfg.write_text(
        """
tools:
  - name: "search_docs"
    module: "my_pkg.tools"
    attr: "search_docs"
  - name: "now"
    module: "my_pkg.tools"
    attr: "now_utc"
    cacheable: false
"""
    )
    registry = ToolRegistry.from_yaml(cfg)
    assert registry.names() == ["now", "search_docs"]
    assert registry.lookup("search_docs").cacheable is True
    assert registry.lookup("now").cacheable is False


def test_from_yaml_missing_section_is_empty(tmp_path: Path) -> None:
    cfg = tmp_path / "impost.yaml"
    cfg.write_text("agents:\n  - id: x\n    name: y\n    entry_point: m:f\n    version: v\n")
    registry = ToolRegistry.from_yaml(cfg)
    assert registry.names() == []


def test_from_yaml_extra_field_rejected(tmp_path: Path) -> None:
    cfg = tmp_path / "impost.yaml"
    cfg.write_text("tools:\n  - name: x\n    module: m\n    attr: f\n    bogus: 1\n")
    with pytest.raises(ValidationError):
        ToolRegistry.from_yaml(cfg)


def test_lookup_unregistered_raises_with_listing() -> None:
    registry = ToolRegistry()
    registry.register(name="alpha", module="m", attr="a")
    registry.register(name="beta", module="m", attr="b")

    with pytest.raises(ToolDispatchError, match="not registered"):
        registry.lookup("missing")


def test_re_register_identical_is_idempotent() -> None:
    registry = ToolRegistry()
    registry.register(name="echo", module="m", attr="f")
    registry.register(name="echo", module="m", attr="f")  # no raise
    assert registry.lookup("echo").attr == "f"


def test_re_register_different_path_raises() -> None:
    registry = ToolRegistry()
    registry.register(name="echo", module="m", attr="f")
    with pytest.raises(ToolDispatchError, match="already registered"):
        registry.register(name="echo", module="m", attr="g")


def test_contains_membership() -> None:
    registry = ToolRegistry()
    registry.register(name="echo", module="m", attr="f")
    assert "echo" in registry
    assert "missing" not in registry


def test_spec_is_frozen() -> None:
    spec = ToolDispatchSpec(name="echo", module="m", attr="f")
    with pytest.raises(ValidationError):  # frozen model rejects assignment
        spec.module = "other"  # type: ignore[misc]
