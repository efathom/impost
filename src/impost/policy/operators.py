"""Condition operators + D6 missing-attribute polarity.

No regex operator, deliberately: ReDoS on an attacker-influenced attribute
inside an authorization hot path is a real risk, and the escape hatch for
genuinely complex predicates is a Cedar/OPA adapter (D1).
"""

from __future__ import annotations

import operator
from collections.abc import Callable, Container, Mapping, Sized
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


def _bool_int_mismatch(a: Any, b: Any) -> bool:
    """True when one operand is a bool and the other is a non-bool int/float.

    Python treats ``True == 1`` and ``False == 0``, which would let a numeric
    JWT claim ``{"mfa": 1}`` bypass ``ne true`` or match ``eq true``.
    """
    return isinstance(a, bool) != isinstance(b, bool) and (
        isinstance(a, (int, float)) and isinstance(b, (int, float))
    )


def _member_without_bool_coercion(actual: Any, expected: Container[Any]) -> bool:
    if isinstance(expected, (list, tuple, set, frozenset)):
        for item in expected:
            if _bool_int_mismatch(actual, item):
                continue
            try:
                if actual == item:
                    return True
            except TypeError:
                continue
        return False
    try:
        return actual in expected
    except TypeError:
        return False


def apply_operator(op: str, *, present: bool, actual: Any, expected: Any) -> bool:
    """Evaluate one condition. Never raises for a known operator.

    ``present`` comes from ``resolve_attr`` and is what D6 keys on. Totality
    matters: ``evaluate`` is on the authorization path, and an exception there
    would have to be handled as a deny, turning a policy typo into an outage.
    """
    if op not in OPERATORS:
        raise ValueError(f"unknown operator {op!r}; expected one of {sorted(OPERATORS)}")

    if op == "exists":
        if not isinstance(expected, bool):
            return False
        return present is expected

    if not present:
        return op in NEGATIVE_OPERATORS

    if op in _COMPARISONS:
        if _bool_int_mismatch(actual, expected):
            return op == "ne"
        try:
            return bool(_COMPARISONS[op](actual, expected))
        except TypeError:
            return False

    if op in {"in", "not_in"}:
        if not isinstance(expected, Container) or isinstance(expected, (str, bytes, Mapping)):
            # Invalid container operand is a policy authoring error; always
            # treat as no-match (never allow `not_in "banned"` to match everyone).
            return False
        contained = _member_without_bool_coercion(actual, expected)
        return contained if op == "in" else not contained

    if op == "contains":
        if (
            not isinstance(actual, Container)
            or not isinstance(actual, Sized)
            or isinstance(actual, Mapping)
        ):
            return False
        if isinstance(actual, (list, tuple, set, frozenset)):
            return _member_without_bool_coercion(expected, actual)
        try:
            return expected in actual
        except TypeError:
            return False

    # startswith
    if not isinstance(actual, str) or not isinstance(expected, str):
        return False
    return actual.startswith(expected)


__all__ = ["NEGATIVE_OPERATORS", "OPERATORS", "POSITIVE_OPERATORS", "apply_operator"]
