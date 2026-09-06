"""build_storage — DSN dispatch must never silently pick the wrong backend."""

from __future__ import annotations

import pytest

from impost.storage.factory import build_storage
from impost.storage.postgres import PostgresStorage
from impost.storage.sqlite import SQLiteStorage


@pytest.mark.parametrize(
    "dsn",
    [
        "postgres://u:p@h/db",
        "postgresql://u:p@h/db",
        "postgresql+asyncpg://u:p@h/db",
        "postgresql+psycopg://u:p@h/db",
    ],
)
def test_postgres_dsns_select_postgres(dsn: str) -> None:
    assert isinstance(build_storage(dsn), PostgresStorage)


@pytest.mark.parametrize(
    "dsn",
    [
        "sqlite:///impost.db",
        "sqlite+aiosqlite:///impost.db",
        ":memory:",
        "impost.db",
        "/var/lib/impost/impost.db",
    ],
)
def test_sqlite_dsns_and_bare_paths_select_sqlite(dsn: str) -> None:
    assert isinstance(build_storage(dsn), SQLiteStorage)


@pytest.mark.parametrize(
    "dsn",
    [
        "postgres:/h/db",  # one slash — a typo, not a URL
        "postgressql://u:p@h/db",  # transposed letters
        "mysql://u:p@h/db",  # wrong engine entirely
        "redis://h:6379",
        "",
    ],
)
def test_unrecognised_dsns_raise(dsn: str) -> None:
    """A typo'd or empty DSN must fail loudly, not become a local SQLite file.

    Regression: anything unrecognised fell through to SQLite, so a mistyped
    production DSN (or an unset ``IMPOST_DSN``) booted cleanly against a
    file-backed database in the process's working directory. Workers claimed
    runs, the API served them, and the data vanished with the container —
    indistinguishable in the logs from a healthy start. Every entry point
    routes through here, so the blast radius was the whole deployment.
    """
    with pytest.raises(ValueError, match="unrecognised storage DSN"):
        build_storage(dsn)


def test_error_names_the_accepted_forms() -> None:
    """The message has to be actionable — an operator sees it mid-deploy."""
    with pytest.raises(ValueError) as excinfo:
        build_storage("postgres:/typo/db")
    message = str(excinfo.value)
    assert "postgresql://" in message
    assert "sqlite://" in message
    assert "postgres:/typo/db" in message


def test_register_storage_scheme_plugin() -> None:
    """Out-of-tree backends plug in by DSN prefix without editing the factory."""
    from impost.storage.factory import build_storage, register_storage_scheme
    from impost.storage.protocol import IStorage
    from impost.storage import factory as _factory

    class _Mem(IStorage):
        def __init__(self, dsn: str) -> None:
            self.dsn = dsn

    register_storage_scheme("mem://", _Mem)
    try:
        store = build_storage("mem://test")
        assert isinstance(store, IStorage)
        assert store.dsn == "mem://test"  # type: ignore[attr-defined]
        # builtins unaffected
        from impost.storage.sqlite import SQLiteStorage

        assert isinstance(build_storage("impost.db"), SQLiteStorage)
    finally:
        del _factory._CUSTOM_SCHEMES["mem://"]
