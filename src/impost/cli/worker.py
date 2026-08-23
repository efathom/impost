"""impost worker — standalone worker process (impost F1).

Runs a single claim/execute + liveness loop pointed at a remote DSN.
No API is served — this is the production deployment shape, where the
control-plane and the workers scale independently.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import click

from impost.worker.pool import run_one_worker


@click.command()
@click.option(
    "--config",
    "config_path",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    default=Path("impost.yaml"),
    show_default=True,
    help="Path to impost.yaml (agent + LLM provider registry).",
)
@click.option(
    "--dsn",
    envvar="IMPOST_DSN",
    default="sqlite+aiosqlite:///impost.db",
    show_default=True,
    help="Storage DSN. Postgres or SQLite. Reads IMPOST_DSN env if unset.",
)
def worker(config_path: Path, dsn: str) -> None:
    """Run a single standalone worker (claim + liveness loop)."""
    try:
        asyncio.run(run_one_worker(dsn=dsn, registry_path=config_path))
    except KeyboardInterrupt:
        click.echo("worker stopped", err=True)
