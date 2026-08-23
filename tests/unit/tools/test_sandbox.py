"""ToolSandboxPolicy — environment allowlist/blocklist (sandbox)."""

from __future__ import annotations

from pathlib import Path

from impost.tools.sandbox import ToolSandboxPolicy, apply_env_policy, load_sandbox_policy

_ENV = {
    "PATH": "/usr/bin",
    "HOME": "/root",
    "ANTHROPIC_API_KEY": "sk-ant-123",
    "IMPOST_SECRET_DSN": "postgresql://secret",
    "DATABASE_URL": "postgresql://prod",
}


def test_blocklist_default_strips_only_deny_prefixes() -> None:
    policy = ToolSandboxPolicy()
    result = apply_env_policy(_ENV, policy)
    assert "PATH" in result
    assert "ANTHROPIC_API_KEY" in result
    assert "DATABASE_URL" in result
    assert "IMPOST_SECRET_DSN" not in result


def test_allowlist_passes_only_listed_keys() -> None:
    policy = ToolSandboxPolicy(env_allowlist=frozenset({"PATH", "HOME"}))
    result = apply_env_policy(_ENV, policy)
    assert set(result) == {"PATH", "HOME"}


def test_deny_prefix_wins_over_allowlist() -> None:
    policy = ToolSandboxPolicy(
        env_allowlist=frozenset({"PATH", "IMPOST_SECRET_DSN"}),
        env_deny_prefixes=("IMPOST_SECRET_",),
    )
    result = apply_env_policy(_ENV, policy)
    assert set(result) == {"PATH"}


def test_extra_deny_prefixes_are_applied_in_blocklist_mode() -> None:
    policy = ToolSandboxPolicy(
        env_deny_prefixes=("IMPOST_SECRET_", "ANTHROPIC_", "DATABASE_URL"),
    )
    result = apply_env_policy(_ENV, policy)
    assert "PATH" in result
    assert "ANTHROPIC_API_KEY" not in result
    assert "DATABASE_URL" not in result


def test_policy_accepts_list_input_for_allowlist() -> None:
    policy = ToolSandboxPolicy(env_allowlist=["PATH"])  # type: ignore[arg-type]
    result = apply_env_policy(_ENV, policy)
    assert set(result) == {"PATH"}


def test_load_sandbox_policy_from_yaml(tmp_path: Path) -> None:
    path = tmp_path / "impost.yaml"
    path.write_text(
        "tool_sandbox:\n"
        "  env_allowlist: [PATH, HOME]\n"
        "  env_deny_prefixes: [IMPOST_SECRET_, ANTHROPIC_]\n"
    )
    policy = load_sandbox_policy(path)
    assert policy.env_allowlist == frozenset({"PATH", "HOME"})
    assert policy.env_deny_prefixes == ("IMPOST_SECRET_", "ANTHROPIC_")


def test_load_sandbox_policy_missing_section_yields_default(tmp_path: Path) -> None:
    path = tmp_path / "impost.yaml"
    path.write_text("agents: []\n")
    policy = load_sandbox_policy(path)
    assert policy.env_allowlist is None
    assert policy.env_deny_prefixes == ("IMPOST_SECRET_",)
