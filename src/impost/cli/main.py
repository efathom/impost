"""impost CLI entry point (impost F1).

Wires the top-level Click group + all subcommand groups. The
``pyproject.toml`` ``[project.scripts]`` entry binds ``impost`` to
``impost.cli.main:main``; keep the ``main()`` callable name stable.
"""

from __future__ import annotations

import click

from impost.cli.admin import admin
from impost.cli.coordinator import coordinator
from impost.cli.db import db
from impost.cli.init import init
from impost.cli.serve import serve
from impost.cli.worker import worker


@click.group()
@click.version_option(package_name="impost")
def cli() -> None:
    """impost — agentic transactional runtime."""


cli.add_command(serve)
cli.add_command(worker)
cli.add_command(coordinator)
cli.add_command(admin)
cli.add_command(init)
cli.add_command(db)


def main() -> None:
    """Console-script entry point — invokes the Click group."""
    cli()


if __name__ == "__main__":
    main()
