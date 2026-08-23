"""impost serve — boot API + N worker processes in one command (impost F1).

Single-process developer-friendly mode: spawns ``--workers`` worker
processes (each with its own claim loop + leader-gated liveness reaper) and
runs the FastAPI control-plane in the foreground. On Ctrl+C / SIGTERM,
terminates the worker pool then exits.

For production, prefer ``impost worker`` as standalone services pointed
at a shared DSN, with the API hosted by a separate ASGI server.
"""

from __future__ import annotations

from pathlib import Path

import click
import uvicorn

from impost.api.app import create_app
from impost.worker.pool import spawn_pool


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
    default="0.0.0.0:8000",
    show_default=True,
    help="host:port for the FastAPI server.",
)
@click.option(
    "--workers",
    type=int,
    default=2,
    show_default=True,
    help="Number of worker processes to spawn alongside the API.",
)
def serve(config_path: Path, dsn: str, bind: str, workers: int) -> None:
    """Run impost: FastAPI control-plane + N worker processes."""
    # Parse --bind BEFORE spawning workers so a typo fails fast instead of
    # tearing down N freshly-spawned processes.
    host, _, port_str = bind.partition(":")
    if not port_str:
        raise click.BadParameter(
            f"--bind expected 'host:port' format, got {bind!r}",
            param_hint="--bind",
        )
    try:
        port = int(port_str)
    except ValueError as exc:
        raise click.BadParameter(
            f"--bind port must be an integer, got {port_str!r}",
            param_hint="--bind",
        ) from exc

    procs = spawn_pool(n=workers, dsn=dsn, registry_path=config_path)
    click.echo(f"Spawned {workers} worker process(es); booting API on {host}:{port}")
    try:
        uvicorn.run(create_app(dsn=dsn), host=host, port=port)
    finally:
        click.echo("Shutting down worker pool...", err=True)
        for p in procs:
            p.terminate()
        for p in procs:
            p.join(timeout=10)
            if p.is_alive():
                # Worker ignored SIGTERM (in-flight run past the join window) —
                # escalate to SIGKILL so we don't leave orphaned processes.
                click.echo(f"worker {p.pid} did not exit; killing", err=True)
                p.kill()
                p.join(timeout=5)
