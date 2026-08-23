"""Shared pytest fixtures.

``postgres_dsn``: session-scoped fixture that starts a disposable Postgres
via testcontainers, applies Alembic migrations to ``head``, and yields a
``postgresql+asyncpg://`` DSN. Postgres-gated tests opt in with the
``postgres`` marker (``pytest -m postgres``). When Docker is unavailable the
fixture skips those tests instead of failing, so the default suite stays
Docker-free. ``IMPOST_TEST_POSTGRES_DSN`` overrides testcontainers for
environments that already have a Postgres running.
"""

from __future__ import annotations

import os
import re
import threading
from collections.abc import Iterator

import pytest


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    """Yield a migrated Postgres DSN, or skip when no Postgres is available."""
    override = os.environ.get("IMPOST_TEST_POSTGRES_DSN")
    if override:
        yield _to_asyncpg_dsn(override)
        return

    try:
        from testcontainers.community.postgres import PostgresContainer
    except ImportError as exc:
        pytest.skip(f"testcontainers[postgres] not installed: {exc}")

    try:
        postgres = PostgresContainer("postgres:16-alpine")
        postgres.start()
    except Exception as exc:  # noqa: BLE001 — Docker/network failures all mean "skip"
        pytest.skip(f"Docker unavailable: {exc}")

    dsn = _to_asyncpg_dsn(postgres.get_connection_url())
    _apply_migrations(dsn)
    try:
        yield dsn
    finally:
        postgres.stop()


def _to_asyncpg_dsn(dsn: str) -> str:
    """testcontainers yields ``postgresql+psycopg2://``; asyncpg needs its driver scheme.

    Rewrites any ``postgres[:driver]://`` variant to ``postgresql+asyncpg://``
    so both ``build_storage`` and alembic's async engine see the right dialect.
    """
    return re.sub(r"^postgres(?:ql)?(?:\+\w+)?://", "postgresql+asyncpg://", dsn, count=1)


def _apply_migrations(dsn: str) -> None:
    """Run alembic up to head against *dsn* on a worker thread.

    env.py calls ``asyncio.run(...)`` internally; the fixture can be resolved
    from inside a running pytest-asyncio event loop, so it must run on a
    thread with no loop installed.
    """
    failure: list[BaseException] = []

    def _target() -> None:
        try:
            from alembic import command as alembic_command

            from impost.cli.db import _build_config, _resolve_alembic_ini

            cfg = _build_config(dsn=dsn, ini_path=_resolve_alembic_ini(None))
            alembic_command.upgrade(cfg, "head")
        except BaseException as exc:  # noqa: BLE001 — re-raised on the caller thread
            failure.append(exc)

    thread = threading.Thread(target=_target)
    thread.start()
    thread.join()
    if failure:
        raise failure[0]
