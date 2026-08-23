"""impost admin policy — CRUD (spec §5.8)."""

from __future__ import annotations

from pathlib import Path

import pytest
from click.testing import CliRunner

from impost.cli.main import cli

VALID = 'effect: forbid\nactions: ["tool:invoke"]\n'


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


@pytest.fixture
def dsn(tmp_path: Path) -> str:
    return f"sqlite+aiosqlite:///{tmp_path / 'policy.db'}"


def _create(runner: CliRunner, dsn: str, tmp_path: Path, name: str, body: str = VALID):
    policy_file = tmp_path / f"{name}.yaml"
    policy_file.write_text(body)
    return runner.invoke(
        cli,
        ["admin", "policy", "create", "--name", name, "--file", str(policy_file), "--dsn", dsn],
    )


def test_list_empty(runner: CliRunner, dsn: str) -> None:
    result = runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn])
    assert result.exit_code == 0, result.output
    assert "no policies" in result.output


def test_create_then_list_and_show(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "deny-tools").exit_code == 0

    listed = runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn])
    assert "deny-tools" in listed.output
    assert "impost-rules" in listed.output

    shown = runner.invoke(cli, ["admin", "policy", "show", "deny-tools", "--dsn", dsn])
    assert shown.exit_code == 0, shown.output
    assert "tool:invoke" in shown.output


def test_create_rejects_an_invalid_policy_before_writing(
    runner: CliRunner, dsn: str, tmp_path: Path
) -> None:
    """Validation happens at write time so a typo never reaches the DB."""
    result = _create(runner, dsn, tmp_path, "bad", body="effect: nonsense\n")
    assert result.exit_code != 0
    assert "failed to validate" in result.output

    listed = runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn])
    assert "no policies" in listed.output


def test_create_rejects_an_unknown_action(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    result = _create(
        runner, dsn, tmp_path, "typo", body='effect: permit\nactions: ["run:cancle"]\n'
    )
    assert result.exit_code != 0
    assert "unknown action" in result.output


def test_create_rejects_an_unknown_engine(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    policy_file = tmp_path / "p.yaml"
    policy_file.write_text(VALID)
    result = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "create",
            "--name",
            "p",
            "--file",
            str(policy_file),
            "--engine",
            "cedar",
            "--dsn",
            dsn,
        ],
    )
    assert result.exit_code != 0
    assert "unknown policy engine" in result.output


def test_duplicate_name_errors(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "dup").exit_code == 0
    second = _create(runner, dsn, tmp_path, "dup")
    assert second.exit_code != 0
    assert "already exists" in second.output


def test_update_replaces_the_body(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    new_file = tmp_path / "new.yaml"
    new_file.write_text('effect: permit\nactions: ["run:read"]\n')
    result = runner.invoke(
        cli, ["admin", "policy", "update", "p", "--file", str(new_file), "--dsn", dsn]
    )
    assert result.exit_code == 0, result.output
    shown = runner.invoke(cli, ["admin", "policy", "show", "p", "--dsn", dsn])
    assert "run:read" in shown.output


def test_disable_then_enable(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    assert runner.invoke(cli, ["admin", "policy", "disable", "p", "--dsn", dsn]).exit_code == 0
    listed = runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn])
    assert "no policies" in listed.output
    all_listed = runner.invoke(cli, ["admin", "policy", "list", "--all", "--dsn", dsn])
    assert "p" in all_listed.output
    assert runner.invoke(cli, ["admin", "policy", "enable", "p", "--dsn", dsn]).exit_code == 0
    assert "p" in runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn]).output


def test_delete(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    assert runner.invoke(cli, ["admin", "policy", "delete", "p", "--dsn", dsn]).exit_code == 0
    assert "no policies" in runner.invoke(cli, ["admin", "policy", "list", "--dsn", dsn]).output


def test_show_unknown_policy_errors(runner: CliRunner, dsn: str) -> None:
    result = runner.invoke(cli, ["admin", "policy", "show", "nope", "--dsn", dsn])
    assert result.exit_code != 0
    assert "not found" in result.output


def test_validate_accepts_a_good_policy(runner: CliRunner, tmp_path: Path) -> None:
    policy_file = tmp_path / "p.yaml"
    policy_file.write_text(VALID)
    result = runner.invoke(cli, ["admin", "policy", "validate", "--file", str(policy_file)])
    assert result.exit_code == 0, result.output
    assert "valid" in result.output


def test_validate_rejects_a_bad_policy_without_a_dsn(runner: CliRunner, tmp_path: Path) -> None:
    """validate is offline — it must not need a database."""
    policy_file = tmp_path / "p.yaml"
    policy_file.write_text("effect: nonsense\n")
    result = runner.invoke(cli, ["admin", "policy", "validate", "--file", str(policy_file)])
    assert result.exit_code != 0
    assert "failed to validate" in result.output


def test_test_reports_which_policy_decided(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "no-tools").exit_code == 0
    result = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "test",
            "--action",
            "tool:invoke",
            "--resource-type",
            "tool",
            "--resource-id",
            "transfer_funds",
            "--principal-sub",
            "u1",
            "--dsn",
            dsn,
        ],
    )
    assert result.exit_code == 0, result.output
    assert "deny" in result.output
    assert "no-tools" in result.output


def test_test_reports_the_default_when_nothing_matches(
    runner: CliRunner, dsn: str, tmp_path: Path
) -> None:
    assert _create(runner, dsn, tmp_path, "no-tools").exit_code == 0
    result = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "test",
            "--action",
            "run:read",
            "--resource-type",
            "run",
            "--principal-sub",
            "u1",
            "--dsn",
            dsn,
        ],
    )
    assert result.exit_code == 0, result.output
    assert "allow" in result.output
    assert "default_effect" in result.output


def test_test_honours_claims_and_default_effect(
    runner: CliRunner, dsn: str, tmp_path: Path
) -> None:
    body = (
        'effect: forbid\nactions: ["tool:invoke"]\n'
        "when:\n  - { attr: principal.claims.role, op: ne, value: admin }\n"
    )
    assert _create(runner, dsn, tmp_path, "admins-only", body=body).exit_code == 0

    denied = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "test",
            "--action",
            "tool:invoke",
            "--resource-type",
            "tool",
            "--principal-sub",
            "u1",
            "--dsn",
            dsn,
        ],
    )
    assert "deny" in denied.output

    allowed = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "test",
            "--action",
            "tool:invoke",
            "--resource-type",
            "tool",
            "--principal-sub",
            "u1",
            "--claims",
            '{"role": "admin"}',
            "--dsn",
            dsn,
        ],
    )
    assert "allow" in allowed.output


def test_test_rejects_an_unknown_action(runner: CliRunner, dsn: str) -> None:
    result = runner.invoke(
        cli,
        [
            "admin",
            "policy",
            "test",
            "--action",
            "run:cancle",
            "--resource-type",
            "run",
            "--principal-sub",
            "u1",
            "--dsn",
            dsn,
        ],
    )
    assert result.exit_code != 0
    assert "unknown action" in result.output


def test_history_lists_revisions(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    new_file = tmp_path / "new.yaml"
    new_file.write_text('effect: permit\nactions: ["run:read"]\n')
    assert (
        runner.invoke(
            cli, ["admin", "policy", "update", "p", "--file", str(new_file), "--dsn", dsn]
        ).exit_code
        == 0
    )

    result = runner.invoke(cli, ["admin", "policy", "history", "p", "--dsn", dsn])
    assert result.exit_code == 0, result.output
    assert "created" in result.output
    assert "updated" in result.output


def test_rollback_restores_an_earlier_revision(runner: CliRunner, dsn: str, tmp_path: Path) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    new_file = tmp_path / "new.yaml"
    new_file.write_text('effect: permit\nactions: ["run:read"]\n')
    assert (
        runner.invoke(
            cli, ["admin", "policy", "update", "p", "--file", str(new_file), "--dsn", dsn]
        ).exit_code
        == 0
    )

    result = runner.invoke(cli, ["admin", "policy", "rollback", "p", "--to", "1", "--dsn", dsn])
    assert result.exit_code == 0, result.output
    shown = runner.invoke(cli, ["admin", "policy", "show", "p", "--dsn", dsn])
    assert "tool:invoke" in shown.output


def test_rollback_to_an_unknown_revision_errors(
    runner: CliRunner, dsn: str, tmp_path: Path
) -> None:
    assert _create(runner, dsn, tmp_path, "p").exit_code == 0
    result = runner.invoke(cli, ["admin", "policy", "rollback", "p", "--to", "99", "--dsn", dsn])
    assert result.exit_code != 0
    assert "revision 99" in result.output
