"""impost coordinator — standalone leader-elected reaper (design 4.2, D1).

Runs the liveness reaper as a dedicated process. Among N coordinator
instances sharing a Postgres, exactly one holds a session-level advisory
lock and runs the reaper; the rest are hot standbys that take over within
a poll tick when the leader's connection drops. Crash/kill/partition
failover is automatic — no TTL, no clock dependency.

Deliberately does not load agents, LLM providers, tools, or the API: it
only needs storage + the coordinator package.
"""

from __future__ import annotations

import asyncio

import click

from impost.coordinator.lease import run_coordinator


@click.command()
@click.option(
    "--dsn",
    envvar="IMPOST_DSN",
    default="sqlite+aiosqlite:///impost.db",
    show_default=True,
    help="Storage DSN. Postgres or SQLite. Reads IMPOST_DSN env if unset.",
)
def coordinator(dsn: str) -> None:
    """Run a standalone coordinator (leader-elected liveness reaper)."""
    try:
        asyncio.run(run_coordinator(dsn=dsn))
    except KeyboardInterrupt:
        click.echo("coordinator stopped", err=True)
