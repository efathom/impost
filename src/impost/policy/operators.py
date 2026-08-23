"""Condition operators + D6 missing-attribute polarity.

No regex operator, deliberately: ReDoS on an attacker-influenced attribute
inside an authorization hot path is a real risk, and the escape hatch for
genuinely complex predicates is a Cedar/OPA adapter (D1).
"""

from __future__ import annotations

import operator
from collections.abc import Callable, Container, Sized
from typing import Any

# Absent attribute -> False. "Is it X?" is not satisfied by an attribute that
# is not there.
POSITIVE_OPERATORS: frozenset[str] = frozenset(
    {"eq", "in", "lt", "lte", "gt", "gte", "contains", "startswith"}
)

# Absent attribute -> True. "Is it NOT X?" IS satisfied by an attribute that is
# not there. This is what makes `forbid ... when claims.role ne admin` fire for
# a principal carrying no role claim (D6).
NEGATIVE_OPERATORS: frozenset[str] = frozenset({"ne", "not_in"})

OPERATORS: frozenset[str] = POSITIVE_OPERATORS | NEGATIVE_OPERATORS | {"exists"}

_COMPARISONS: dict[str, Callable[[Any, Any], bool]] = {
    "eq": operator.eq,
    "ne": operator.ne,
    "lt": operator.lt,
    "lte": operator.le,
    "gt": operator.gt,
    "gte": operator.ge,
}


def apply_operator(op: str, *, present: bool, actual: Any, expected: Any) -> bool:
    """Evaluate one condition. Never raises for a known operator.

    ``present`` comes from ``resolve_attr`` and is what D6 keys on. Totality
    matters: ``evaluate`` is on the authorization path, and an exception there
    would have to be handled as a deny, turning a policy typo into an outage.
    """
    if op not in OPERATORS:
        raise ValueError(f"unknown operator {op!r}; expected one of {sorted(OPERATORS)}")

    if op == "exists":
        return present is bool(expected)

    if not present:
        return op in NEGATIVE_OPERATORS

    if op in _COMPARISONS:
        try:
            return bool(_COMPARISONS[op](actual, expected))
        except TypeError:
            return False

    if op in {"in", "not_in"}:
        if not isinstance(expected, Container) or isinstance(expected, str | bytes):
            # `in` against a non-container is a policy authoring error; treat
            # as no-match rather than raising mid-evaluation.
            return op == "not_in"
        contained = actual in expected
        return contained if op == "in" else not contained

    if op == "contains":
        if not isinstance(actual, Container) or not isinstance(actual, Sized):
            return False
        try:
            return expected in actual
        except TypeError:
            return False

    # startswith
    if not isinstance(actual, str) or not isinstance(expected, str):
        return False
    return actual.startswith(expected)


__all__ = ["NEGATIVE_OPERATORS", "OPERATORS", "POSITIVE_OPERATORS", "apply_operator"]
