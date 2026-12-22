"""impost admin policy — policy CRUD (spec §5.8).

Deliberately NOT policy-gated (D8). This is the break-glass path: an operator
who locks themselves out with a bad rule repairs it with the DSN they already
hold. The trust model is unchanged — database access has always been total
authority — and gating it would make a bad `forbid` unrecoverable.
"""

from __future__ import annotations

import asyncio
import getpass
from pathlib import Path
from uuid import uuid4

import click

from impost.errors import StorageError
from impost.policy.registry import is_known_engine, known_engine_names
from impost.policy.rules import parse_rule
from impost.storage.factory import build_storage

_DSN_HELP = "Storage DSN. Reads IMPOST_DSN env if unset."
_DEFAULT_DSN = "sqlite+aiosqlite:///impost.db"


def _actor() -> str:
    """Best-effort operator identity for the revision trail."""
    try:
        return getpass.getuser()
    except Exception:  # noqa: BLE001 — no controlling terminal, containers, etc.
        return "unknown"


def _validate_source(engine: str, source: str) -> None:
    """Reject an unevaluatable policy before it reaches the database."""
    if engine == "none" or not is_known_engine(engine):
        valid = [name for name in known_engine_names() if name != "none"]
        raise click.ClickException(f"unknown policy engine {engine!r}; expected one of {valid}")
    if engine != "impost-rules":
        return
    try:
        parse_rule(source)
    except Exception as exc:
        raise click.ClickException(f"policy failed to validate: {exc}") from exc


@click.group("policy")
def policy_group() -> None:
    """Policy management: list / show / create / update / enable / disable / delete."""


@policy_group.command("list")
@click.option("--all", "show_all", is_flag=True, help="Include disabled policies.")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_list(show_all: bool, dsn: str) -> None:
    """List policies (name / engine / enabled / updated)."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            rows = await storage.list_policies(enabled_only=not show_all)
            if not rows:
                click.echo("no policies")
                return
            click.echo(f"{'NAME':<32} {'ENGINE':<16} {'ENABLED':<9} UPDATED_AT")
            for row in rows:
                click.echo(
                    f"{row.name:<32} {row.engine:<16} "
                    f"{str(row.enabled).lower():<9} {row.updated_at.isoformat()}"
                )
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("show")
@click.argument("name")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_show(name: str, dsn: str) -> None:
    """Print a policy's metadata + source."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            row = await storage.get_policy(name=name)
            if row is None:
                raise click.ClickException(f"policy {name!r} not found")
            click.echo(f"name:        {row.name}")
            click.echo(f"id:          {row.id}")
            click.echo(f"engine:      {row.engine}")
            click.echo(f"enabled:     {str(row.enabled).lower()}")
            click.echo(f"description: {row.description or '-'}")
            click.echo(f"updated_at:  {row.updated_at.isoformat()}")
            click.echo("---")
            click.echo(row.source)
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("create")
@click.option("--name", required=True, help="Unique policy name.")
@click.option(
    "--file",
    "source_file",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to the policy source.",
)
@click.option("--engine", default="impost-rules", show_default=True, help="Evaluating engine.")
@click.option("--description", default=None, help="Human-readable note.")
@click.option("--disabled", is_flag=True, help="Create in a disabled state.")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_create(
    name: str,
    source_file: Path,
    engine: str,
    description: str | None,
    disabled: bool,
    dsn: str,
) -> None:
    """Create a policy from a source file."""
    source = source_file.read_text()
    _validate_source(engine, source)

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            try:
                await storage.create_policy(
                    id=str(uuid4()),
                    name=name,
                    engine=engine,
                    source=source,
                    description=description,
                    enabled=not disabled,
                    actor=_actor(),
                )
            except StorageError as exc:
                raise click.ClickException(str(exc)) from exc
            click.echo(f"created policy {name}")
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("update")
@click.argument("name")
@click.option(
    "--file",
    "source_file",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to the replacement policy source.",
)
@click.option("--description", default=None, help="Replace the description.")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_update(name: str, source_file: Path, description: str | None, dsn: str) -> None:
    """Replace a policy's source, appending a revision."""
    source = source_file.read_text()

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            existing = await storage.get_policy(name=name)
            if existing is None:
                raise click.ClickException(f"policy {name!r} not found")
            _validate_source(existing.engine, source)
            await storage.update_policy(
                name=name,
                source=source,
                enabled=existing.enabled,
                description=description if description is not None else existing.description,
                actor=_actor(),
            )
            click.echo(f"updated policy {name}")
        finally:
            await storage.close()

    asyncio.run(go())


def _set_enabled(name: str, dsn: str, *, enabled: bool) -> None:
    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            existing = await storage.get_policy(name=name)
            if existing is None:
                raise click.ClickException(f"policy {name!r} not found")
            await storage.update_policy(
                name=name,
                source=existing.source,
                enabled=enabled,
                description=existing.description,
                actor=_actor(),
            )
            click.echo(f"{'enabled' if enabled else 'disabled'} policy {name}")
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("enable")
@click.argument("name")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_enable(name: str, dsn: str) -> None:
    """Enable a policy."""
    _set_enabled(name, dsn, enabled=True)


@policy_group.command("disable")
@click.argument("name")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_disable(name: str, dsn: str) -> None:
    """Disable a policy without deleting it."""
    _set_enabled(name, dsn, enabled=False)


@policy_group.command("delete")
@click.argument("name")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_delete(name: str, dsn: str) -> None:
    """Delete a policy. Its revision history is retained."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            try:
                await storage.delete_policy(name=name, actor=_actor())
            except LookupError as exc:
                raise click.ClickException(str(exc)) from exc
            click.echo(f"deleted policy {name}")
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("validate")
@click.option(
    "--file",
    "source_file",
    required=True,
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to the policy source.",
)
@click.option("--engine", default="impost-rules", show_default=True, help="Evaluating engine.")
def policy_validate(source_file: Path, engine: str) -> None:
    """Validate a policy file without touching the database.

    Offline by design so it can run in CI or a pre-commit hook where no DSN
    exists.
    """
    _validate_source(engine, source_file.read_text())
    click.echo(f"{source_file}: valid {engine} policy")


@policy_group.command("test")
@click.option("--action", required=True, help="Action to test, e.g. tool:invoke.")
@click.option("--resource-type", required=True, help="Resource type, e.g. tool.")
@click.option("--resource-id", default=None, help="Resource id.")
@click.option("--principal-sub", required=True, help="Principal subject to test as.")
@click.option("--claims", default=None, help="Extra principal claims as a JSON object.")
@click.option("--attributes", default=None, help="Attribute bag as a JSON object.")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
@click.option(
    "--default-effect",
    type=click.Choice(["allow", "deny"]),
    default="allow",
    show_default=True,
    help="default_effect to evaluate under; match your impost.yaml.",
)
def policy_test(
    action: str,
    resource_type: str,
    resource_id: str | None,
    principal_sub: str,
    claims: str | None,
    attributes: str | None,
    dsn: str,
    default_effect: str,
) -> None:
    """Evaluate a hypothetical request against the live policy set.

    Reports WHICH policy decided, not just the effect — that is the difference
    between an authorable policy system and trial and error.
    """
    import json

    from impost.auth import Principal
    from impost.policy import Effect, PolicyRequest, validate_action, validate_resource_type
    from impost.policy.registry import build_engine

    try:
        validate_action(action)
        validate_resource_type(resource_type)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

    try:
        parsed_claims = json.loads(claims) if claims else {}
        parsed_attributes = json.loads(attributes) if attributes else {}
    except json.JSONDecodeError as exc:
        raise click.ClickException(f"invalid JSON: {exc}") from exc
    if not isinstance(parsed_claims, dict):
        raise click.ClickException("--claims must be a JSON object")
    if not isinstance(parsed_attributes, dict):
        raise click.ClickException("--attributes must be a JSON object")

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            engine = build_engine("impost-rules", default_effect=Effect(default_effect))
            rows = await storage.list_policies(enabled_only=True)
            from impost.policy import PolicySource

            try:
                await engine.load(
                    [
                        PolicySource(id=r.id, name=r.name, engine=r.engine, source=r.source)
                        for r in rows
                        if r.engine == "impost-rules"
                    ]
                )
            except ValueError as exc:
                raise click.ClickException(f"policy set does not compile: {exc}") from exc

            decision = await engine.evaluate(
                PolicyRequest(
                    principal=Principal(sub=principal_sub, claims=parsed_claims),
                    action=action,
                    resource_type=resource_type,
                    resource_id=resource_id,
                    attributes=parsed_attributes,
                )
            )
            names = {r.id: r.name for r in rows}
            deciding = names.get(decision.policy_id or "", "-")
            click.echo(f"effect:  {decision.effect.value}")
            click.echo(f"policy:  {deciding}")
            click.echo(f"reason:  {decision.reason}")
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("history")
@click.argument("name")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_history(name: str, dsn: str) -> None:
    """List a policy's revision history, oldest first."""

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            row = await storage.get_policy(name=name)
            if row is None:
                raise click.ClickException(f"policy {name!r} not found")
            revisions = await storage.list_policy_revisions(policy_id=row.id)
            click.echo(f"{'REV':<6} {'CHANGE':<10} {'ACTOR':<16} CREATED_AT")
            for revision in revisions:
                click.echo(
                    f"{revision.revision:<6} {revision.change:<10} "
                    f"{revision.actor:<16} {revision.created_at.isoformat()}"
                )
        finally:
            await storage.close()

    asyncio.run(go())


@policy_group.command("rollback")
@click.argument("name")
@click.option("--to", "target", type=int, required=True, help="Revision number to restore.")
@click.option("--dsn", envvar="IMPOST_DSN", default=_DEFAULT_DSN, show_default=True, help=_DSN_HELP)
def policy_rollback(name: str, target: int, dsn: str) -> None:
    """Restore a policy's source from an earlier revision.

    Recorded as a new revision rather than by rewinding history — the audit
    trail is append-only, so a rollback is itself an auditable event.
    """

    async def go() -> None:
        storage = build_storage(dsn)
        await storage.initialize()
        try:
            row = await storage.get_policy(name=name)
            if row is None:
                raise click.ClickException(f"policy {name!r} not found")
            revisions = await storage.list_policy_revisions(policy_id=row.id)
            match = next((r for r in revisions if r.revision == target), None)
            if match is None:
                raise click.ClickException(
                    f"policy {name!r} has no revision {target}; "
                    f"available: {[r.revision for r in revisions]}"
                )
            _validate_source(row.engine, match.source)
            await storage.update_policy(
                name=name,
                source=match.source,
                enabled=row.enabled,
                description=row.description,
                actor=_actor(),
            )
            click.echo(f"rolled {name} back to revision {target}")
        finally:
            await storage.close()

    asyncio.run(go())
