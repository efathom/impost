"""Operator semantics, especially D6 missing-attribute polarity.

D6: a missing attribute makes POSITIVE operators false and NEGATIVE operators
true. `forbid ... when principal.claims.role ne admin` must fire for a
principal with no role claim at all. The opposite reading exempts every
unclaimed principal from every forbid rule — failing open precisely for the
least-privileged identities.
"""

from __future__ import annotations

from typing import Any

import pytest

from impost.policy.operators import OPERATORS, apply_operator

POSITIVE = ["eq", "in", "lt", "lte", "gt", "gte", "contains", "startswith"]
NEGATIVE = ["ne", "not_in"]


@pytest.mark.parametrize("op", POSITIVE)
def test_positive_operators_are_false_when_the_attribute_is_absent(op: str) -> None:
    assert apply_operator(op, present=False, actual=None, expected="anything") is False


@pytest.mark.parametrize("op", NEGATIVE)
def test_negative_operators_are_true_when_the_attribute_is_absent(op: str) -> None:
    """The D6 rule that actually matters — see module docstring."""
    assert apply_operator(op, present=False, actual=None, expected=["admin"]) is True


def test_every_operator_is_classified() -> None:
    """No operator may be added without deciding its absence polarity."""
    assert frozenset(POSITIVE) | frozenset(NEGATIVE) | {"exists"} == OPERATORS


@pytest.mark.parametrize(
    ("op", "actual", "expected", "want"),
    [
        ("eq", "admin", "admin", True),
        ("eq", "user", "admin", False),
        ("ne", "user", "admin", True),
        ("ne", "admin", "admin", False),
        ("in", "admin", ["admin", "ops"], True),
        ("in", "user", ["admin", "ops"], False),
        ("not_in", "user", ["admin"], True),
        ("not_in", "admin", ["admin"], False),
        ("lt", 500, 1000, True),
        ("lt", 1000, 1000, False),
        ("lte", 1000, 1000, True),
        ("gt", 1500, 1000, True),
        ("gte", 1000, 1000, True),
        ("contains", ["a", "b"], "a", True),
        ("contains", ["a", "b"], "z", False),
        ("contains", "abc", "b", True),
        ("startswith", "prod-db", "prod-", True),
        ("startswith", "dev-db", "prod-", False),
    ],
)
def test_present_attribute_comparisons(op: str, actual: Any, expected: Any, want: bool) -> None:
    assert apply_operator(op, present=True, actual=actual, expected=expected) is want


def test_exists_tests_presence_directly() -> None:
    assert apply_operator("exists", present=True, actual=None, expected=True) is True
    assert apply_operator("exists", present=False, actual=None, expected=True) is False
    assert apply_operator("exists", present=False, actual=None, expected=False) is True
    assert apply_operator("exists", present=True, actual="x", expected=False) is False


def test_incomparable_types_are_false_not_an_exception() -> None:
    """evaluate() must be total — a type mismatch cannot raise (spec §5.1)."""
    assert apply_operator("lt", present=True, actual="abc", expected=5) is False
    assert apply_operator("gt", present=True, actual=None, expected=5) is False
    assert apply_operator("contains", present=True, actual=5, expected="x") is False
    assert apply_operator("startswith", present=True, actual=5, expected="x") is False
    assert apply_operator("in", present=True, actual="x", expected=5) is False


def test_unknown_operator_raises() -> None:
    """Unknown operators are a compile-time error, not an evaluation one."""
    with pytest.raises(ValueError, match="unknown operator"):
        apply_operator("regex", present=True, actual="a", expected="a")
