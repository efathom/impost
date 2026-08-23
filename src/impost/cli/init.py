"""impost init — scaffold a starter project layout (impost F1).

Writes a minimal ``impost.yaml`` at the target path. Operators add their
own ``llm_providers`` + agents + tools after the initial scaffold; see
``examples/impost.yaml`` for a fuller template.
"""

from __future__ import annotations

from pathlib import Path

import click

_DEFAULT_IMPOST_YAML = """\
# impost.yaml — operator-supplied agent + LLM provider + tool config.
# See examples/impost.yaml for a fully populated example.

llm_providers: []
agents: []

# Tool sandbox (optional). Omit for the default blocklist behaviour
# (strip IMPOST_SECRET_*). Set ``env_allowlist`` to pass only the listed
# keys to tool subprocesses. See examples/impost.yaml for details.
# tool_sandbox:
#   env_allowlist: [PATH, HOME, LANG, TMPDIR]
#   env_deny_prefixes: [IMPOST_SECRET_]
"""


@click.command()
@click.argument(
    "path",
    type=click.Path(file_okay=False, path_type=Path),
    default=Path("."),
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Overwrite an existing impost.yaml if present.",
)
def init(path: Path, force: bool) -> None:
    """Scaffold ``impost.yaml`` in PATH (default: current directory)."""
    path.mkdir(parents=True, exist_ok=True)
    target = path / "impost.yaml"
    if target.exists() and not force:
        raise click.ClickException(
            f"{target} already exists. Re-run with --force to overwrite.",
        )
    target.write_text(_DEFAULT_IMPOST_YAML)
    click.echo(f"Wrote {target}")
