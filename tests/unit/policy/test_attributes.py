"""Dotted-path resolution + the namespace policies are written against."""

from __future__ import annotations

from impost.auth import Principal
from impost.policy import PolicyRequest
from impost.policy.attributes import build_namespace, resolve_attr


def test_resolve_returns_present_flag_and_value() -> None:
    ns = {"principal": {"claims": {"role": "admin"}}}
    assert resolve_attr("principal.claims.role", ns) == (True, "admin")


def test_resolve_reports_absence_rather_than_raising() -> None:
    """Absence is data, not an error — D6 depends on distinguishing it."""
    ns = {"principal": {"claims": {}}}
    assert resolve_attr("principal.claims.role", ns) == (False, None)
    assert resolve_attr("nope.entirely", ns) == (False, None)


def test_resolve_treats_a_non_mapping_midpath_as_absent() -> None:
    ns = {"tool": {"name": "search"}}
    assert resolve_attr("tool.name.deeper", ns) == (False, None)


def test_resolve_distinguishes_present_none_from_absent() -> None:
    """A stored null must not read as missing — they mean different things."""
    ns = {"resource": {"owner_sub": None}}
    assert resolve_attr("resource.owner_sub", ns) == (True, None)


def test_namespace_exposes_principal_action_and_resource() -> None:
    req = PolicyRequest(
        principal=Principal(sub="u1", iss="acme", claims={"role": "admin"}),
        action="run:cancel",
        resource_type="run",
        resource_id="r1",
        attributes={"resource": {"owner_sub": "u2", "status": "running"}},
    )
    ns = build_namespace(req)
    assert resolve_attr("principal.sub", ns) == (True, "u1")
    assert resolve_attr("principal.iss", ns) == (True, "acme")
    assert resolve_attr("principal.claims.role", ns) == (True, "admin")
    assert resolve_attr("action", ns) == (True, "run:cancel")
    assert resolve_attr("resource.type", ns) == (True, "run")
    assert resolve_attr("resource.id", ns) == (True, "r1")
    assert resolve_attr("resource.owner_sub", ns) == (True, "u2")


def test_namespace_passes_through_extra_namespaces() -> None:
    """Tool dispatch adds tool.* / run.* alongside resource.* (spec §5.3)."""
    req = PolicyRequest(
        principal=Principal(sub="u1"),
        action="tool:invoke",
        resource_type="tool",
        resource_id="transfer_funds",
        attributes={
            "tool": {
                "name": "transfer_funds",
                "capability": "WRITE_PRIVATE",
                "args": {"amount": 500},
            },
            "run": {"id": "r1"},
        },
    )
    ns = build_namespace(req)
    assert resolve_attr("tool.capability", ns) == (True, "WRITE_PRIVATE")
    assert resolve_attr("tool.args.amount", ns) == (True, 500)
    assert resolve_attr("run.id", ns) == (True, "r1")


def test_request_attributes_cannot_shadow_principal() -> None:
    """A caller-supplied 'principal' key must not spoof the real identity."""
    req = PolicyRequest(
        principal=Principal(sub="real"),
        action="run:read",
        resource_type="run",
        attributes={"principal": {"sub": "spoofed"}},
    )
    ns = build_namespace(req)
    assert resolve_attr("principal.sub", ns) == (True, "real")
