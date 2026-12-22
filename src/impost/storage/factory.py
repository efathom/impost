"""Storage factory — DSN → IStorage selector shared by worker / CLI / API.

Centralises the DSN-prefix → backend mapping so worker/pool.py, the CLI
admin commands, and the API lifespan all agree on which driver to use
for a given DSN. Without this, the selector drifts across call sites
(e.g. ``startswith("postgres")`` vs ``startswith(("postgres://",
"postgresql://", "postgresql+"))``) and silently picks the wrong backend
for unusual DSNs.
"""

from __future__ import annotations

import re
from collections.abc import Callable

from sqlalchemy.engine import make_url

from impost.storage.postgres import PostgresStorage
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage

POSTGRES_PREFIXES = ("postgres://", "postgresql://", "postgresql+")
SQLITE_PREFIXES = ("sqlite://", "sqlite+")

# Fallback regex to mask `://user:password@` when SQLAlchemy's URL parser
# rejects a malformed DSN.
_CRED_RE = re.compile(r"(://[^:/@\s]+):([^@/\s]+)@")


def redact_dsn(dsn: str) -> str:
    """Return *dsn* with any embedded password replaced by ``***``.

    Safe to pass to structured logs, exception messages, and CLI output.
    """
    try:
        return make_url(dsn).render_as_string(hide_password=True)
    except Exception:  # noqa: BLE001
        return _CRED_RE.sub(r"\1:***@", dsn)


def normalize_async_dsn(dsn: str) -> str:
    """Normalize sync/bare DSNs to SQLAlchemy async driver URLs.

    - ``postgres://...`` / ``postgresql://...`` -> ``postgresql+asyncpg://...``
    - ``sqlite://...`` -> ``sqlite+aiosqlite://...``
    - ``:memory:`` -> ``sqlite+aiosqlite:///:memory:``
    - bare filesystem path -> ``sqlite+aiosqlite:///<path>``
    - already-async URLs (e.g. ``postgresql+asyncpg://``, ``sqlite+aiosqlite://``)
      are returned unchanged.
    """
    if dsn.startswith("postgres://"):
        return "postgresql+asyncpg://" + dsn[len("postgres://") :]
    if dsn.startswith("postgresql://"):
        return "postgresql+asyncpg://" + dsn[len("postgresql://") :]
    if dsn.startswith("sqlite://"):
        return "sqlite+aiosqlite://" + dsn[len("sqlite://") :]
    if dsn == ":memory:":
        return "sqlite+aiosqlite:///:memory:"
    if not _SCHEME_RE.match(dsn) and dsn.strip() != "":
        return f"sqlite+aiosqlite:///{dsn}"
    return dsn


# Out-of-tree backends: DSN prefix -> factory(dsn) -> IStorage (P0-ext).
# Checked before builtins so plugins can add schemes without editing this file.
_CUSTOM_SCHEMES: dict[str, Callable[[str], IStorage]] = {}


def register_storage_scheme(prefix: str, factory: Callable[[str], IStorage]) -> None:
    """Register a storage backend for DSNs starting with *prefix*."""
    _CUSTOM_SCHEMES[prefix] = factory


# A URL scheme per RFC 3986, minus single-letter schemes so a Windows drive
# path (``C:\impost.db``) is still read as a path rather than a bad scheme.
_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]+:")


def build_storage(dsn: str) -> IStorage:
    """Construct a fresh IStorage backed by the appropriate driver for *dsn*.

    Recognised Postgres prefixes: ``postgres://``, ``postgresql://``, and
    SQLAlchemy driver variants like ``postgresql+asyncpg://``. Recognised
    SQLite prefixes: ``sqlite://`` and driver variants like
    ``sqlite+aiosqlite://``. Also accepts ``:memory:`` and bare filesystem
    paths, which SQLiteStorage normalises to a ``sqlite+aiosqlite:///`` URL.

    Anything else raises ``ValueError``. It used to fall through to SQLite,
    which turned a typo (``postgres:/host/db``, ``postgressql://…``) or an
    empty ``IMPOST_DSN`` into a silent boot against a file-backed SQLite
    database in the process's working directory — indistinguishable in the
    logs from a healthy start, and gone with the container. Every entry point
    (API lifespan, worker pool, coordinator, admin CLI) routes through here,
    so failing loudly is the difference between a crash on deploy and losing
    production data quietly.

    Caller is responsible for ``await storage.initialize()`` (open pool /
    set up sqlite pragmas) and ``await storage.close()`` on shutdown.
    """
    for prefix, factory in _CUSTOM_SCHEMES.items():
        if dsn.startswith(prefix):
            return factory(dsn)
    if dsn.startswith(POSTGRES_PREFIXES):
        return PostgresStorage(dsn)
    if dsn.startswith(SQLITE_PREFIXES) or dsn == ":memory:":
        return SQLiteStorage(dsn)
    # A bare path (``impost.db``, ``/var/lib/impost/impost.db``) is a
    # long-standing accepted spelling for SQLite. Anything that *looks* like it
    # carries a URL scheme is a mistake, not a path — including the near-misses
    # that matter most (``postgres:/h/db`` with one slash, ``postgressql://``),
    # which is why this tests for a scheme rather than for ``://``.
    if not _SCHEME_RE.match(dsn) and dsn.strip() != "":
        return SQLiteStorage(dsn)
    raise ValueError(
        f"unrecognised storage DSN {redact_dsn(dsn)!r}: expected a Postgres URL "
        f"({', '.join(POSTGRES_PREFIXES)}), a SQLite URL "
        f"({', '.join(SQLITE_PREFIXES)}), or a filesystem path for SQLite"
    )


__all__ = [
    "POSTGRES_PREFIXES",
    "SQLITE_PREFIXES",
    "build_storage",
    "normalize_async_dsn",
    "redact_dsn",
    "register_storage_scheme",
]
