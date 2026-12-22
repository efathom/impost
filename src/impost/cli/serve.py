"""impost serve — boot API + N worker processes in one command (impost F1).

Single-process developer-friendly mode: spawns ``--workers`` worker
processes (each with its own claim loop + leader-gated liveness reaper) and
runs the FastAPI control-plane in the foreground. On Ctrl+C / SIGTERM,
terminates the worker pool then exits.

For production, prefer ``impost worker`` as standalone services pointed
at a shared DSN, with the API hosted by a separate ASGI server.
"""

from __future__ import annotations

import time
from pathlib import Path

import click
import uvicorn

from impost.api.app import create_app
from impost.policy.config import load_policy_config
from impost.storage.factory import POSTGRES_PREFIXES
from impost.worker.pool import spawn_pool


def _parse_bind(bind: str) -> tuple[str, int]:
    """Parse ``host:port`` or ``[ipv6]:port`` and validate TCP port bounds."""
    host, sep, port_str = bind.rpartition(":")
    if not sep or not port_str:
        raise click.BadParameter(
            f"--bind expected 'host:port' format, got {bind!r}",
            param_hint="--bind",
        )
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if not host:
        raise click.BadParameter(
            f"--bind host must not be empty, got {bind!r}",
            param_hint="--bind",
        )
    try:
        port = int(port_str)
    except ValueError as exc:
        raise click.BadParameter(
            f"--bind port must be an integer, got {port_str!r}",
            param_hint="--bind",
        ) from exc
    if not (1 <= port <= 65535):
        raise click.BadParameter(
            f"--bind port must be between 1 and 65535, got {port}",
            param_hint="--bind",
        )
    return host, port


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
@click.option(
    "--bind",
    default="127.0.0.1:8000",
    show_default=True,
    help="host:port for the FastAPI server.",
)
@click.option(
    "--workers",
    type=click.IntRange(min=0),
    default=1,
    show_default=True,
    help="Number of worker processes to spawn alongside the API.",
)
def serve(config_path: Path, dsn: str, bind: str, workers: int) -> None:
    """Run impost: FastAPI control-plane + N worker processes."""
    # Parse --bind and load policy config BEFORE spawning workers so any config
    # typo fails fast instead of tearing down freshly-spawned processes.
    host, port = _parse_bind(bind)
    policy_config = load_policy_config(config_path)

    if workers > 1 and not dsn.startswith(POSTGRES_PREFIXES):
        click.echo(
            "warning: running multiple worker processes against SQLite is not "
            "recommended (use Postgres for multi-worker deployments)",
            err=True,
        )

    procs = spawn_pool(n=workers, dsn=dsn, registry_path=config_path)
    click.echo(f"Spawned {workers} worker process(es); booting API on {host}:{port}")
    try:
        uvicorn.run(
            create_app(dsn=dsn, policy_config=policy_config),
            host=host,
            port=port,
        )
    finally:
        click.echo("Shutting down worker pool...", err=True)
        for p in procs:
            p.terminate()
        deadline = time.monotonic() + 10.0
        for p in procs:
            remaining = max(0.0, deadline - time.monotonic())
            p.join(timeout=remaining)
            if p.is_alive():
                # Worker ignored SIGTERM (in-flight run past the join window) —
                # escalate to SIGKILL so we don't leave orphaned processes.
                click.echo(f"worker {p.pid} did not exit; killing", err=True)
                p.kill()
                p.join(timeout=5)
