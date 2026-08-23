"""Smoke tests for the impost CLI (impost F1).

These tests exercise the Click application surface without booting
uvicorn, spawning worker processes, or running real Alembic migrations.

What's covered:

* ``impost --help`` + ``impost --version`` — top-level group + metadata
  wiring (validates ``[project.scripts]`` entry stays callable).
* ``impost {serve,worker,admin,init,db} --help`` — each subcommand is
  importable and exposes a help screen.
* ``impost admin run --help`` — sub-subgroup is reachable.
* ``impost init`` — end-to-end: writes a real impost.yaml to ``tmp_path``.
* ``impost db upgrade`` — alembic.command.upgrade is invoked with a
  Config object pointing at the repo-root alembic.ini (mocked so no
  actual migration runs).
* ``impost admin run list`` — confirms deferred-stub behaviour exits
  non-zero with the documented "Deferred to v1.1" message.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner

from impost.cli.main import cli


@pytest.fixture
def runner() -> CliRunner:
    return CliRunner()


def test_top_level_help_lists_subcommands(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    for name in ("serve", "worker", "admin", "init", "db"):
        assert name in result.output, f"--help should mention {name!r}; got: {result.output}"


def test_top_level_version_runs(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["--version"])
    assert result.exit_code == 0, result.output
    # ``click.version_option(package_name="impost")`` prints "cli, version X".
    # Don't pin the exact version string — installed version differs by env.
    assert "version" in result.output.lower()


@pytest.mark.parametrize("subcommand", ["serve", "worker", "admin", "init", "db"])
def test_subcommand_help_runs(runner: CliRunner, subcommand: str) -> None:
    result = runner.invoke(cli, [subcommand, "--help"])
    assert result.exit_code == 0, result.output
    assert subcommand in result.output.lower()


def test_admin_run_help_runs(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["admin", "run", "--help"])
    assert result.exit_code == 0, result.output
    for sub in ("list", "inspect", "cancel", "replay"):
        assert sub in result.output


def test_admin_saga_help_runs(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["admin", "saga", "--help"])
    assert result.exit_code == 0, result.output
    assert "compensate" in result.output


def test_admin_worker_help_runs(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["admin", "worker", "--help"])
    assert result.exit_code == 0, result.output
    for sub in ("list", "kill"):
        assert sub in result.output


def test_admin_messages_help_runs(runner: CliRunner) -> None:
    result = runner.invoke(cli, ["admin", "messages", "--help"])
    assert result.exit_code == 0, result.output
    assert "purge" in result.output


def test_admin_messages_purge_unknown_thread_errors(runner: CliRunner, tmp_path: Path) -> None:
    """purging a nonexistent thread exits non-zero with a clear message."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'purge.db'}"
    result = runner.invoke(
        cli,
        ["admin", "messages", "purge", "--thread", "thread-does-not-exist", "--dsn", dsn],
    )
    assert result.exit_code != 0
    assert "not found" in result.output


def test_init_writes_impost_yaml(runner: CliRunner, tmp_path: Path) -> None:
    result = runner.invoke(cli, ["init", str(tmp_path)])
    assert result.exit_code == 0, result.output
    yaml_path = tmp_path / "impost.yaml"
    assert yaml_path.exists()
    body = yaml_path.read_text()
    # Empty-but-instructive scaffold: shape only, no example entries that
    # would import-fail (e.g. `my_pkg.agents:build_hello`).
    assert "agents:" in body
    assert "llm_providers:" in body
    assert "hello" not in body
    assert str(yaml_path) in result.output


def test_init_refuses_to_overwrite_without_force(runner: CliRunner, tmp_path: Path) -> None:
    (tmp_path / "impost.yaml").write_text("existing: true\n")
    result = runner.invoke(cli, ["init", str(tmp_path)])
    assert result.exit_code != 0, result.output
    assert "already exists" in result.output


def test_init_force_overwrites_existing(runner: CliRunner, tmp_path: Path) -> None:
    (tmp_path / "impost.yaml").write_text("existing: true\n")
    result = runner.invoke(cli, ["init", "--force", str(tmp_path)])
    assert result.exit_code == 0, result.output
    assert "existing: true" not in (tmp_path / "impost.yaml").read_text()


def test_admin_run_list_empty(runner: CliRunner, tmp_path: Path) -> None:
    """run list against an empty DB prints \"no runs\" and exits 0."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'runs.db'}"
    result = runner.invoke(cli, ["admin", "run", "list", "--dsn", dsn])
    assert result.exit_code == 0, result.output
    assert "no runs" in result.output


def test_admin_saga_compensate_unknown_saga_errors(runner: CliRunner, tmp_path: Path) -> None:
    """compensating a nonexistent saga exits non-zero with a clear message."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'sagas.db'}"
    result = runner.invoke(
        cli, ["admin", "saga", "compensate", "saga-does-not-exist", "--dsn", dsn]
    )
    assert result.exit_code != 0
    assert "not found" in result.output


def test_admin_worker_list_empty(runner: CliRunner, tmp_path: Path) -> None:
    """worker list against an empty DB prints \"no workers\" and exits 0."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'workers.db'}"
    result = runner.invoke(cli, ["admin", "worker", "list", "--dsn", dsn])
    assert result.exit_code == 0, result.output
    assert "no workers" in result.output


def test_admin_worker_kill_unknown_worker_errors(runner: CliRunner, tmp_path: Path) -> None:
    """killing a nonexistent worker exits non-zero with a clear message."""
    dsn = f"sqlite+aiosqlite:///{tmp_path / 'workers.db'}"
    result = runner.invoke(cli, ["admin", "worker", "kill", "worker-does-not-exist", "--dsn", dsn])
    assert result.exit_code != 0
    assert "not found" in result.output


def test_db_upgrade_invokes_alembic(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``impost db upgrade`` calls alembic.command.upgrade with our config."""
    # Stub the alembic.ini so the resolver finds something usable when the
    # CLI is invoked from tmp_path (which has no alembic.ini).
    ini = tmp_path / "alembic.ini"
    ini.write_text("[alembic]\nscript_location = .\nsqlalchemy.url = sqlite:///:memory:\n")

    captured: dict[str, Any] = {}

    def fake_upgrade(cfg: Any, revision: str) -> None:
        captured["cfg"] = cfg
        captured["revision"] = revision

    # Patch on the cli.db module — that's where the import lives.
    from impost.cli import db as db_module

    monkeypatch.setattr(db_module.alembic_command, "upgrade", fake_upgrade)

    result = runner.invoke(
        cli,
        ["db", "upgrade", "head", "--config", str(ini), "--dsn", "sqlite:///x.db"],
    )
    assert result.exit_code == 0, result.output
    assert captured["revision"] == "head"
    # cfg is the Alembic Config object — verify the dsn override propagated
    # to sqlalchemy.url on the Config (no process-env mutation).
    assert captured["cfg"] is not None
    assert captured["cfg"].get_main_option("sqlalchemy.url") == "sqlite:///x.db"
    assert "Upgraded to head" in result.output


def test_db_revision_invokes_alembic(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ini = tmp_path / "alembic.ini"
    ini.write_text("[alembic]\nscript_location = .\nsqlalchemy.url = sqlite:///:memory:\n")

    fake_revision = MagicMock()
    from impost.cli import db as db_module

    monkeypatch.setattr(db_module.alembic_command, "revision", fake_revision)

    result = runner.invoke(
        cli,
        [
            "db",
            "revision",
            "-m",
            "add foo column",
            "--no-autogenerate",
            "--config",
            str(ini),
        ],
    )
    assert result.exit_code == 0, result.output
    fake_revision.assert_called_once()
    kwargs = fake_revision.call_args.kwargs
    assert kwargs["message"] == "add foo column"
    assert kwargs["autogenerate"] is False
    assert "Created revision" in result.output


def test_db_upgrade_errors_on_missing_alembic_ini(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If neither --config nor any default alembic.ini exists, raise ClickException.

    ``_resolve_alembic_ini`` has three implicit sources, and the test has to
    silence ALL of them or it proves nothing. Silencing only the repo-root
    constant and the CWD made the outcome depend on how impost happened to be
    installed: editable installs have no bundled copy so the test passed,
    while a wheel install bundles ``impost/alembic.ini``, resolution
    succeeded, and the test failed. Testing against a built wheel is exactly
    when you want this to be trustworthy.
    """
    from impost.cli import db as db_module

    monkeypatch.setattr(db_module, "_bundled_alembic_ini", lambda: None)
    monkeypatch.setattr(db_module, "_EDITABLE_ALEMBIC_INI", tmp_path / "missing.ini")
    monkeypatch.chdir(tmp_path)

    result = runner.invoke(cli, ["db", "upgrade", "head"])
    assert result.exit_code != 0
    assert "alembic.ini not found" in result.output


def test_resolve_alembic_ini_prefers_the_explicit_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--config beats every implicit source, bundled copy included."""
    from impost.cli import db as db_module

    bundled = tmp_path / "bundled.ini"
    bundled.touch()
    override = tmp_path / "explicit.ini"
    override.touch()
    monkeypatch.setattr(db_module, "_bundled_alembic_ini", lambda: bundled)

    assert db_module._resolve_alembic_ini(override) == override


def test_resolve_alembic_ini_prefers_bundled_over_repo_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A wheel install must use its bundled copy, not a stray repo-root file.

    This is the branch the missing-ini test used to depend on implicitly; it
    now has its own coverage so the resolution order is pinned in both
    install layouts rather than only in whichever one CI happens to use.
    """
    from impost.cli import db as db_module

    bundled = tmp_path / "bundled.ini"
    bundled.touch()
    repo_root = tmp_path / "repo.ini"
    repo_root.touch()
    monkeypatch.setattr(db_module, "_bundled_alembic_ini", lambda: bundled)
    monkeypatch.setattr(db_module, "_EDITABLE_ALEMBIC_INI", repo_root)

    assert db_module._resolve_alembic_ini(None) == bundled


def test_resolve_alembic_ini_falls_back_to_repo_root_then_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Editable installs fall through to the repo root, then to $CWD."""
    from impost.cli import db as db_module

    monkeypatch.setattr(db_module, "_bundled_alembic_ini", lambda: None)
    monkeypatch.chdir(tmp_path)

    repo_root = tmp_path / "repo.ini"
    repo_root.touch()
    monkeypatch.setattr(db_module, "_EDITABLE_ALEMBIC_INI", repo_root)
    assert db_module._resolve_alembic_ini(None) == repo_root

    # Nothing on disk anywhere -> the CWD guess, which _build_config rejects.
    monkeypatch.setattr(db_module, "_EDITABLE_ALEMBIC_INI", tmp_path / "missing.ini")
    assert db_module._resolve_alembic_ini(None) == tmp_path / "alembic.ini"
