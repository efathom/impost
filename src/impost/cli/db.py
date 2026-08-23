"""impost db — Alembic migration wrapper (impost F1).

Programmatic ``alembic.config.Config`` + ``alembic.command`` invocations
keep us inside the Python process (no subprocess, no shell quoting, no
$PATH dependence). The DSN is plumbed onto the AlembicConfig as
``sqlalchemy.url`` — ``env.py`` reads either ``ALEMBIC_DB_URL`` (env)
*or* ``sqlalchemy.url`` (config), so we avoid mutating the process
environment from the CLI.
"""

from __future__ import annotations

from importlib.resources import as_file, files
from pathlib import Path

import click
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig

_DSN_HELP = (
    "Storage DSN. If set, overrides alembic.ini's sqlalchemy.url on the "
    "in-memory AlembicConfig AND any exported ALEMBIC_DB_URL. Reads "
    "IMPOST_DSN if unset."
)
# Editable-install fallback: alembic.ini lives at the repo root.
_EDITABLE_ALEMBIC_INI = Path(__file__).resolve().parents[3] / "alembic.ini"


def _bundled_alembic_ini() -> Path | None:
    """Return the wheel-bundled ``impost/alembic.ini``, or None when absent.

    Shipped via ``[tool.hatch.build.targets.wheel.force-include]`` and located
    through ``importlib.resources`` so the lookup works for any install layout
    (site-packages, zip-app, etc.). Absent in an editable install, where the
    file lives at the repo root instead.

    A named module-level function rather than an inline branch so tests can
    neutralise this source the same way they neutralise
    ``_EDITABLE_ALEMBIC_INI``. Without a symmetric handle, a test that wants
    "no alembic.ini anywhere" can only silence some of the sources and its
    result depends on whether the package was installed editable or as a
    wheel.
    """
    bundled = files("impost").joinpath("alembic.ini")
    if not bundled.is_file():
        return None
    # `as_file` returns a real Path even when the package lives in a zip.
    # Used as a context manager for zip-safe access; AlembicConfig only
    # needs the string path, so we materialise it once.
    with as_file(bundled) as path:
        return path if path.exists() else None


def _resolve_alembic_ini(override: Path | None) -> Path:
    """Pick an alembic.ini path.

    Resolution order:

    1. Explicit ``override`` (``--config``) wins.
    2. Wheel-bundled ``impost/alembic.ini`` (see ``_bundled_alembic_ini``).
    3. Editable-install fallback at the repo root (`<repo>/alembic.ini`).
    4. ``$CWD/alembic.ini`` — last-ditch fallback for ad-hoc invocations.

    The returned path is not guaranteed to exist: source 4 is a guess, and
    ``_build_config`` raises a ClickException when it turns out to be wrong.
    """
    if override is not None:
        return override
    bundled = _bundled_alembic_ini()
    if bundled is not None:
        return bundled
    if _EDITABLE_ALEMBIC_INI.exists():
        return _EDITABLE_ALEMBIC_INI
    return Path.cwd() / "alembic.ini"


def _resolve_script_location(script_location: str, ini_path: Path) -> Path:
    """Resolve a relative ``script_location`` to an absolute path.

    Tries two anchors in order:

    1. The ini file's parent directory (works for editable installs where
       alembic.ini sits at repo root and points at ``src/impost/storage/migrations``).
    2. The ``impost.storage.migrations`` package located via
       ``importlib.resources`` (works for wheel installs where the
       repo-relative path doesn't exist on disk).
    """
    candidate = (ini_path.parent / script_location).resolve()
    if candidate.exists():
        return candidate
    # Wheel-install fallback: locate the migrations package directly.
    pkg = files("impost.storage").joinpath("migrations")
    with as_file(pkg) as path:
        return Path(str(path)).resolve()


def _build_config(*, dsn: str | None, ini_path: Path) -> AlembicConfig:
    """Build an AlembicConfig honouring --dsn / IMPOST_DSN.

    Resolves ``script_location`` to an absolute path anchored at the ini
    file's parent directory so ``impost db upgrade`` works regardless of
    CWD. Sets ``sqlalchemy.url`` directly on the Config (no process-env
    mutation) — ``env.py`` reads the config option as fallback when
    ``ALEMBIC_DB_URL`` is unset.
    """
    if not ini_path.exists():
        raise click.ClickException(f"alembic.ini not found at {ini_path}")
    cfg = AlembicConfig(str(ini_path))

    # alembic.ini ships with `script_location = src/impost/storage/migrations`,
    # which is relative to CWD. Anchor it to the ini file's directory; fall
    # back to the `impost.storage.migrations` package for wheel installs
    # where the repo-relative path doesn't resolve.
    script_location = cfg.get_main_option("script_location")
    if script_location is not None and not Path(script_location).is_absolute():
        cfg.set_main_option(
            "script_location",
            str(_resolve_script_location(script_location, ini_path)),
        )

    if dsn:
        cfg.set_main_option("sqlalchemy.url", dsn)
        # Marker read by env.py so an exported ALEMBIC_DB_URL cannot silently
        # redirect an explicit --dsn / IMPOST_DSN to a different database.
        cfg.set_main_option("impost_dsn_explicit", "1")
    return cfg


@click.group()
def db() -> None:
    """Database migrations: upgrade / revision."""


@db.command("upgrade")
@click.argument("revision", default="head")
@click.option("--dsn", envvar="IMPOST_DSN", default=None, help=_DSN_HELP)
@click.option(
    "--config",
    "ini_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Path to alembic.ini (default: repo root or CWD).",
)
def db_upgrade(revision: str, dsn: str | None, ini_path: Path | None) -> None:
    """Apply Alembic migrations up to REVISION (default: head)."""
    cfg = _build_config(dsn=dsn, ini_path=_resolve_alembic_ini(ini_path))
    alembic_command.upgrade(cfg, revision)
    click.echo(f"Upgraded to {revision}")


@db.command("revision")
@click.option("-m", "--message", required=True, help="Short revision description.")
@click.option(
    "--autogenerate/--no-autogenerate",
    default=True,
    show_default=True,
    help="Diff models vs DB to autogenerate the revision.",
)
@click.option("--dsn", envvar="IMPOST_DSN", default=None, help=_DSN_HELP)
@click.option(
    "--config",
    "ini_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=None,
    help="Path to alembic.ini (default: repo root or CWD).",
)
def db_revision(
    message: str,
    autogenerate: bool,
    dsn: str | None,
    ini_path: Path | None,
) -> None:
    """Create a new Alembic revision file."""
    cfg = _build_config(dsn=dsn, ini_path=_resolve_alembic_ini(ini_path))
    alembic_command.revision(cfg, message=message, autogenerate=autogenerate)
    click.echo(f"Created revision: {message!r}")
