"""ToolSandboxPolicy — environment allowlist/blocklist (sandbox)."""

from __future__ import annotations

from pathlib import Path

from impost.tools.sandbox import ToolSandboxPolicy, apply_env_policy, load_sandbox_policy

_ENV = {
    "PATH": "/usr/bin",
    "HOME": "/root",
    "ANTHROPIC_API_KEY": "sk-ant-123",
    "AWS_SECRET_ACCESS_KEY": "aws-secret",
    "GITHUB_TOKEN": "ghp-123",
    "DB_PASSWORD": "hunter2",
    "IMPOST_SECRET_DSN": "postgresql://secret",
    "DATABASE_URL": "postgresql://prod",
    "APP_MODE": "production",
}


def test_blocklist_default_strips_secret_like_keys() -> None:
    """P1-02: default denies prefixes (IMPOST_SECRET_, AWS_), secret suffixes
    (_KEY, _SECRET, _TOKEN, _PASSWORD) and exact names (DATABASE_URL)."""
    policy = ToolSandboxPolicy()
    result = apply_env_policy(_ENV, policy)
    assert result == {"PATH": "/usr/bin", "HOME": "/root", "APP_MODE": "production"}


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


def test_deny_suffix_and_exact_cover_each_rule() -> None:
    assert apply_env_policy({"A_KEY": "x"}, ToolSandboxPolicy()) == {}
    assert apply_env_policy({"A_SECRET": "x"}, ToolSandboxPolicy()) == {}
    assert apply_env_policy({"A_TOKEN": "x"}, ToolSandboxPolicy()) == {}
    assert apply_env_policy({"A_PASSWORD": "x"}, ToolSandboxPolicy()) == {}
    assert apply_env_policy({"DATABASE_URL": "x"}, ToolSandboxPolicy()) == {}
    assert apply_env_policy({"AWS_REGION": "x"}, ToolSandboxPolicy()) == {}
    # Non-secret lookalikes still pass.
    assert apply_env_policy({"MONKEY": "x"}, ToolSandboxPolicy()) == {"MONKEY": "x"}
    assert apply_env_policy({"KEYBOARD": "x"}, ToolSandboxPolicy()) == {"KEYBOARD": "x"}


def test_custom_suffix_and_exact_rules() -> None:
    policy = ToolSandboxPolicy(env_deny_suffixes=("_URL",), env_deny_exact=frozenset({"APP_MODE"}))
    result = apply_env_policy(_ENV, policy)
    assert "DATABASE_URL" not in result
    assert "APP_MODE" not in result
    assert "PATH" in result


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
    assert policy.env_deny_prefixes == ("IMPOST_SECRET_", "AWS_")
    assert policy.policies == {}


def test_load_sandbox_policy_with_per_tool_policies(tmp_path: Path) -> None:
    path = tmp_path / "impost.yaml"
    path.write_text(
        "tool_sandbox:\n"
        "  env_allowlist: [PATH]\n"
        "  policies:\n"
        "    risky_tool:\n"
        "      env_allowlist: [PATH, HOME]\n"
    )
    policy = load_sandbox_policy(path)
    assert policy.env_allowlist == frozenset({"PATH"})
    assert policy.policies["risky_tool"].env_allowlist == frozenset({"PATH", "HOME"})
