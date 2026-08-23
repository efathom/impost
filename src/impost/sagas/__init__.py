"""impost saga support — compensator decorator + process-global registry."""

from __future__ import annotations

from impost.sagas.registry import (
    CompensatorBinding,
    clear_registry,
    compensator,
    lookup_compensator,
    registered_forwards,
)

__all__ = [
    "CompensatorBinding",
    "clear_registry",
    "compensator",
    "lookup_compensator",
    "registered_forwards",
]
