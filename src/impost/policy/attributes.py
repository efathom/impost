"""Attribute namespace construction + dotted-path resolution (spec §5.3).

Resolution returns ``(present, value)`` rather than a sentinel or an
exception because D6's missing-attribute polarity turns on distinguishing
"absent" from "present and falsy" — a stored ``None`` is not a missing
attribute, and conflating them silently changes which ``forbid`` rules fire.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from impost.policy.protocol import PolicyRequest


def resolve_attr(path: str, namespace: Mapping[str, Any]) -> tuple[bool, Any]:
    """Resolve a dotted ``path`` against ``namespace``.

    Returns ``(True, value)`` when every segment resolves, ``(False, None)``
    otherwise — including when a mid-path segment is not a mapping.
    """
    current: Any = namespace
    for part in path.split("."):
        if not isinstance(current, Mapping) or part not in current:
            return False, None
        current = current[part]
    return True, current


def build_namespace(request: PolicyRequest) -> dict[str, Any]:
    """Build the flat namespace a policy's ``attr`` paths are resolved against.

    ``principal``, ``action``, ``resource.type`` and ``resource.id`` are
    written LAST so a caller-supplied attribute bag cannot shadow them. The
    enforcement point builds ``attributes``, but treating it as untrusted here
    costs nothing and removes a whole class of spoofing bug.
    """
    namespace: dict[str, Any] = dict(request.attributes)

    raw_resource = namespace.get("resource")
    resource: dict[str, Any] = dict(raw_resource) if isinstance(raw_resource, Mapping) else {}
    resource["type"] = request.resource_type
    if request.resource_id is not None:
        resource["id"] = request.resource_id
    else:
        resource.pop("id", None)
    namespace["resource"] = resource

    principal_ns: dict[str, Any] = {
        "sub": request.principal.sub,
        "claims": request.principal.claims,
    }
    if request.principal.iss is not None:
        principal_ns["iss"] = request.principal.iss
    if request.principal.aud is not None:
        principal_ns["aud"] = request.principal.aud
    namespace["principal"] = principal_ns
    namespace["action"] = request.action
    return namespace


__all__ = ["build_namespace", "resolve_attr"]
