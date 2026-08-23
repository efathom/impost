"""Alembic environment — wires impost.storage.models into autogenerate."""

from __future__ import annotations

import asyncio
import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from impost.storage.models import Base

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# Allow ALEMBIC_DB_URL env var to override alembic.ini's sqlalchemy.url.
# Useful for running autogenerate / upgrade against SQLite during development
# without needing a Postgres instance.
#
# An explicit CLI --dsn always wins. `impost db` marks the URL it set with
# ``impost_dsn_explicit`` so we can tell "operator typed --dsn" apart from
# "value came from alembic.ini"; without that distinction an exported
# ALEMBIC_DB_URL silently redirected `impost db upgrade --dsn <prod>` to a
# different database, which is about the worst outcome a migration tool has.
if env_db_url := os.environ.get("ALEMBIC_DB_URL"):
    if config.get_main_option("impost_dsn_explicit", "") == "1":
        print(  # noqa: T201 -- alembic env.py has no logger configured yet
            "impost: ignoring ALEMBIC_DB_URL because --dsn/IMPOST_DSN was given explicitly"
        )
    else:
        config.set_main_option("sqlalchemy.url", env_db_url)

target_metadata = Base.metadata


def do_run_migrations(connection: Connection) -> None:
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


if context.is_offline_mode():
    context.configure(url=config.get_main_option("sqlalchemy.url"), target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(run_migrations_online())
