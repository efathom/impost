"""impost admin — operator-facing run + saga + worker management (impost F1).

Subgroups follow the plan layout:

* ``impost admin run list / inspect / cancel / replay`` — run lifecycle.
* ``impost admin messages purge`` — GDPR right-to-erasure.
* ``impost admin saga compensate`` — saga compensation.
* ``impost admin worker list / kill`` — worker pool management.

All commands are implemented. Storage handles come from
``impost.storage.factory.build_storage`` — we deliberately do NOT touch
the API's ``impost.api.deps._storage`` singleton from CLI code (the CLI
is not the API lifespan).
"""

from __future__ import annotations

import asyncio
import importlib
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import click

from impost.cli.policy import policy_group
from impost.errors import StorageError
from impost.storage.factory import build_storage
from impost.storage.protocol import WorkerRow

_DSN_HELP = "Storage DSN. Reads IMPOST_DSN env if unset."
_DEFAULT_DSN = "sqlite+aiosqlite:///impost.db"


def _load_compensator_modules(config_path: Path) -> list[str]:
    """Import the modules named by impost.yaml so @compensator decorators run.

    Returns the forward-tool names registered afterwards. Compensator bindings
    are a property of the operator's *code*, established at import time — a
    process that never imports that code sees an empty registry, which
    ``compensate_saga`` cannot distinguish from "the operator deleted the
    compensator" and treats as a hard failure.

    Import errors are surfaced rather than swallowed: silently continuing
    would reproduce the empty-registry failure this exists to prevent.
    """
    import yaml

    from impost.sagas import registered_forwards
    from impost.tools.registry import ToolRegistry

    if not config_path.exists():
        raise click.ClickException(
            f"{config_path} not found. Compensators register at module import time, so "
            "this command needs the config that names your tool modules; pass "
            "--config <path/to/impost.yaml>."
        )
    doc = yaml.safe_load(config_path.read_text()) or {}
    if not isinstance(doc, dict):
        raise click.ClickException(f"{config_path} must contain a YAML mapping")
    modules = {
        entry["module"]
        for entry in (doc.get("tools") or [])
        if isinstance(entry, dict) and "module" in entry
    }
    # Agent entry points often define tools (and their compensators) too.
    for entry in doc.get("agents") or []:
        entry_point = entry.get("entry_point", "") if isinstance(entry, dict) else ""
        if ":" in entry_point:
            modules.add(entry_point.split(":", 1)[0])
    for module in sorted(modules):
        try:
            importlib.import_module(module)
        except ImportError as exc:
            raise click.ClickException(
                f"could not import {module!r} from {config_path}: {exc}"
            ) from exc
    # Touch the registry so a malformed tools: section fails here, not later.
    ToolRegistry.from_yaml(config_path)
    return registered_forwards()


@click.group()
def admin() -> None:
    """Operator commands: inspect + manage runs, sagas, workers."""


admin.add_command(policy_group)


# ---------------------------------------------------------------------------
# admin run …
# ---------------------------------------------------------------------------


@admin.group("run")
def run_group() -> None:
    """Run lifecycle: list / inspect / cancel / replay."""


@run_group.command("list")
@click.option(
    "--status",
    default=None,
    help=(
        "Filter by run status "
        "(queued/running/requires_action/cancelling/completed/failed/cancelled)."
    ),
)
@click.option("--limit", default=50, show_default=True, help="Max runs to print (1..1000).")
@click.option("--offset", default=0, show_default=True, help="Skip this many runs (pagination).")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def run_list(status: str | None, limit: int, offset: int, dsn: str) -> None:
    """List runs, newest first (status / age / claimed worker)."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            rows = await storage.list_runs(status=status, limit=limit, offset=offset)
            if not rows:
                click.echo("no runs")
                return
            click.echo(
                f"{'ID':<38} {'STATUS':<15} {'THREAD':<22} {'WORKER':<22} "
                f"{'CREATED_AT':<27} FINISHED_AT"
            )
            for row in rows:
                worker = row.claimed_by_worker or "-"
                finished = row.finished_at.isoformat() if row.finished_at else "-"
                click.echo(
                    f"{row.id:<38} {row.status:<15} {row.thread_id:<22} {worker:<22} "
                    f"{row.created_at.isoformat():<27} {finished}"
                )
        finally:
            await storage.close()

    asyncio.run(go())


@run_group.command("inspect")
@click.argument("run_id")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def run_inspect(run_id: str, dsn: str) -> None:
    """Print a run's full row as JSON."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            row = await storage.get_run(run_id)
            if row is None:
                raise click.ClickException(f"run {run_id!r} not found")
            click.echo(row.model_dump_json(indent=2))
        finally:
            await storage.close()

    asyncio.run(go())


@run_group.command("cancel")
@click.argument("run_id")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def run_cancel(run_id: str, dsn: str) -> None:
    """Cancel a non-terminal run."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            try:
                cancelled = await storage.cancel_run(run_id=run_id)
            except LookupError as exc:
                raise click.ClickException(str(exc)) from exc
            if not cancelled:
                raise click.ClickException(
                    f"run {run_id!r} is already in a terminal state; nothing to cancel",
                )
            click.echo(f"cancelled run {run_id}")
        finally:
            await storage.close()

    asyncio.run(go())


@run_group.command("replay")
@click.argument("source_run_id")
@click.option(
    "--checkpoint-id",
    required=True,
    help="Checkpoint id to clone the run from.",
)
@click.option(
    "--new-run-id",
    default=None,
    help="Override the new run id (defaults to a fresh UUID).",
)
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def run_replay(
    source_run_id: str,
    checkpoint_id: str,
    new_run_id: str | None,
    dsn: str,
) -> None:
    """Clone a run from a checkpoint into a new queued run."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            target_id = new_run_id or str(uuid4())
            try:
                row = await storage.replay_from_checkpoint(
                    source_run_id=source_run_id,
                    checkpoint_id=checkpoint_id,
                    new_run_id=target_id,
                )
            except LookupError as exc:
                raise click.ClickException(str(exc)) from exc
            click.echo(row.model_dump_json(indent=2))
        finally:
            await storage.close()

    asyncio.run(go())


# ---------------------------------------------------------------------------
# admin saga …
# ---------------------------------------------------------------------------


@admin.group("saga")
def saga_group() -> None:
    """Saga management: list / force compensation."""


@saga_group.command("list")
@click.option(
    "--status",
    "saga_status",
    default=None,
    type=click.Choice(["forward", "compensating", "compensated", "compensation_failed"]),
    help="Filter by saga status.",
)
@click.option("--limit", default=50, show_default=True, type=click.IntRange(1, 1000))
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def saga_list(saga_status: str | None, limit: int, dsn: str) -> None:
    """List sagas (id / run_id / status / created_at)."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            if not hasattr(storage, "list_sagas"):
                raise click.ClickException("active storage backend does not support saga listing")
            rows = await storage.list_sagas(status=saga_status, limit=limit)
            if not rows:
                click.echo("no sagas")
                return
            click.echo(f"{'SAGA_ID':<38} {'RUN_ID':<38} {'STATUS':<20} CREATED_AT")
            for row in rows:
                click.echo(
                    f"{row.id:<38} {row.run_id:<38} {row.status:<20} {row.created_at.isoformat()}"
                )
        finally:
            await storage.close()

    asyncio.run(go())


@saga_group.command("compensate")
@click.argument("saga_id")
@click.option(
    "--step-seq",
    type=int,
    default=None,
    help="Reset only this step's failed compensation row (per-row retry).",
)
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
@click.option(
    "--config",
    "config_path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=Path("impost.yaml"),
    show_default=True,
    help="Path to impost.yaml. Imports the tool modules that register compensators.",
)
def saga_compensate(saga_id: str, step_seq: int | None, dsn: str, config_path: Path) -> None:
    """Re-trigger compensation for a saga end-to-end.

    Without ``--step-seq`` every ``failed`` compensation row is reset to
    ``pending`` and the whole saga re-runs its compensators in reverse
    ``step_seq`` order. With ``--step-seq`` only that single row is reset.
    Completed rows are never re-fired (that would double-compensate).

    ``--config`` is required in substance, not just convenience: compensators
    register themselves via ``@compensator`` at module import time into a
    process-global registry. A CLI process that never imports the operator's
    tool modules has an empty registry, so every row resolves as
    ``not_registered`` — and ``compensate_saga`` then marks each one failed,
    re-failing exactly the rows this command was invoked to retry.
    """

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            saga = await storage.get_saga(saga_id)
            if saga is None:
                raise click.ClickException(f"saga {saga_id!r} not found")

            # Import the operator's tool + agent modules so their @compensator
            # decorators run BEFORE anything is reset. Resetting rows first and
            # then discovering an empty registry is the failure mode this whole
            # check exists to prevent: compensate_saga would mark every reset
            # row 'not_registered' and fail it again.
            # to_thread: reading the config and importing operator modules is
            # blocking work, and module import in particular can be slow.
            registered = await asyncio.to_thread(_load_compensator_modules, config_path)
            if not registered:
                raise click.ClickException(
                    f"no compensators registered after loading {config_path}. "
                    "Compensation would mark every row 'not_registered' and fail the "
                    "saga. Check that the tools:/agents: sections name the modules "
                    "whose @compensator decorators define this saga's compensators."
                )
            click.echo(f"loaded {len(registered)} compensator(s): {', '.join(registered)}")

            if step_seq is None:
                try:
                    reset = await storage.request_compensation(saga_id=saga_id)
                except LookupError as exc:
                    raise click.ClickException(str(exc)) from exc
                click.echo(f"reset {reset} failed compensation(s)")
            else:
                try:
                    await storage.reset_compensation(saga_id=saga_id, step_seq=step_seq)
                except (LookupError, StorageError) as exc:
                    raise click.ClickException(str(exc)) from exc
                click.echo(f"reset compensation for saga {saga_id} step_seq {step_seq}")

            from impost.coordinator.saga_replay import compensate_saga
            from impost.tools.gateway import ToolGateway
            from impost.tools.sandbox import load_sandbox_policy

            sandbox = load_sandbox_policy(config_path)
            gateway = ToolGateway(sandbox=sandbox, policies=sandbox.policies)
            ok = await compensate_saga(
                saga_id=saga_id,
                run_id=saga.run_id,
                storage=storage,
                gateway=gateway,
            )
            if ok:
                click.echo(f"saga {saga_id} compensated")
            else:
                raise click.ClickException(
                    f"saga {saga_id} reached compensation_failed; see the SSE "
                    "compensation_failed events for per-row reasons",
                )
        finally:
            await storage.close()

    asyncio.run(go())


# ---------------------------------------------------------------------------
# admin worker …
# ---------------------------------------------------------------------------


@admin.group("worker")
def worker_group() -> None:
    """Worker pool management: list / kill."""


@worker_group.command("list")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
@click.option(
    "--group-by-host",
    is_flag=True,
    help="Group workers by hostname instead of the flat per-row listing.",
)
def worker_list(dsn: str, group_by_host: bool) -> None:
    """List registered workers (id / hostname / pid / heartbeat / status)."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            rows = await storage.list_workers()
            if not rows:
                click.echo("no workers")
                return
            if group_by_host:
                by_host: dict[str, list[WorkerRow]] = {}
                for row in rows:
                    by_host.setdefault(row.hostname, []).append(row)
                for hostname, host_rows in by_host.items():
                    click.echo(f"== {hostname} ==")
                    for row in host_rows:
                        click.echo(
                            f"  {row.id:<38} {row.status:<9} gen={row.fencing_generation} "
                            f"pid={row.pid} heartbeat={row.last_heartbeat_at.isoformat()} "
                            f"run={row.current_run_id or '-'}"
                        )
                return
            click.echo(
                f"{'ID':<38} {'STATUS':<9} {'GEN':<4} {'HOST':<20} {'PID':<7} "
                f"{'HEARTBEAT_AT':<27} CURRENT_RUN"
            )
            for row in rows:
                click.echo(
                    f"{row.id:<38} {row.status:<9} {row.fencing_generation:<4} "
                    f"{row.hostname:<20} {row.pid:<7} "
                    f"{row.last_heartbeat_at.isoformat():<27} {row.current_run_id or '-'}"
                )
        finally:
            await storage.close()

    asyncio.run(go())


@worker_group.command("kill")
@click.argument("worker_id")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def worker_kill(worker_id: str, dsn: str) -> None:
    """Force-terminate a worker and reclaim its in-flight runs.

    Marks the worker ``dead`` and returns every non-terminal run it still
    claims to the queue (fencing bumped so a still-alive worker gets
    FencingViolation and releases).
    """

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            try:
                reclaimed = await storage.kill_worker(worker_id=worker_id)
            except LookupError as exc:
                raise click.ClickException(str(exc)) from exc
            click.echo(f"killed worker {worker_id}; reclaimed {reclaimed} in-flight run(s)")
        finally:
            await storage.close()

    asyncio.run(go())


# ---------------------------------------------------------------------------
# admin messages …
# ---------------------------------------------------------------------------


@admin.group("messages")
def messages_group() -> None:
    """Message log management: GDPR right-to-erasure."""


@messages_group.command("purge")
@click.option("--thread", "thread_id", required=True, help="Thread whose message log to erase.")
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Count what would be deleted without deleting anything.",
)
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def messages_purge(thread_id: str, dry_run: bool, dsn: str) -> None:
    """Hard-delete a thread's message log (right-to-erasure).

    Removes every ``messages`` row for the thread. Run / step / event /
    checkpoint / saga history is preserved — the durable record of what
    happened stays, the conversational text is erased.
    """

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            try:
                count = await storage.delete_messages(thread_id=thread_id, dry_run=dry_run)
            except LookupError as exc:
                raise click.ClickException(str(exc)) from exc
            if dry_run:
                click.echo(f"DRY RUN — would delete {count} message(s) for thread {thread_id}")
            else:
                click.echo(f"deleted {count} message(s) for thread {thread_id}")
        finally:
            await storage.close()

    asyncio.run(go())


# ---------------------------------------------------------------------------
# admin purge … (retention)
# ---------------------------------------------------------------------------


@admin.command("purge")
@click.option(
    "--before",
    required=True,
    type=click.DateTime(),
    help=(
        "Delete derived logs (events/steps/checkpoints/sagas/interrupts/"
        "tool_invocations) of terminal runs finished before this datetime."
    ),
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Count what would be deleted without deleting anything.",
)
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def purge(before: datetime, dry_run: bool, dsn: str) -> None:
    """Purge derived logs of old terminal runs (retention).

    Retains each run's summary row, thread, and agent; sheds the append-only
    event/step/checkpoint/saga/interrupt/tool-invocation logs that grow without
    bound. After purging a run, ``impost admin run replay`` can no longer clone
    it from a checkpoint.
    """
    # click.DateTime returns naive when the input has no offset; assume UTC.
    cutoff = before if before.tzinfo is not None else before.replace(tzinfo=UTC)

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            result = await storage.purge_before(before=cutoff, dry_run=dry_run)
            if dry_run:
                click.echo("DRY RUN — no rows deleted:")
            click.echo(result.model_dump_json(indent=2))
        finally:
            await storage.close()

    asyncio.run(go())


__all__ = ["admin"]
