"""impost — agentic transactional runtime."""

from __future__ import annotations

from impost.errors import (
    FencingViolation,
    ImpostError,
    ReplayInconsistency,
    StorageError,
    ToolDispatchError,
    WorkerShouldReleaseRun,
)
from impost.logging_setup import configure_logging
from impost.storage.protocol import IStorage
from impost.storage.sqlite import SQLiteStorage
from impost.wire.events import ImpostEvent
from impost.wire.status import RunStatus, is_terminal_status

__version__ = "1.0.0"

__all__ = [
    "FencingViolation",
    "IStorage",
    "ImpostError",
    "ImpostEvent",
    "ReplayInconsistency",
    "RunStatus",
    "SQLiteStorage",
    "StorageError",
    "ToolDispatchError",
    "WorkerShouldReleaseRun",
    "__version__",
    "configure_logging",
    "is_terminal_status",
]
