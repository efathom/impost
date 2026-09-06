"""impost policy engine — pluggable authorization (impost 4.4)."""

from __future__ import annotations

from impost.policy.null import NullPolicyEngine
from impost.policy.protocol import (
    ACTIONS,
    RESOURCE_TYPES,
    WILDCARD,
    Decision,
    Effect,
    IPolicyEngine,
    PolicyRequest,
    PolicySource,
    validate_action,
    validate_resource_type,
)
from impost.policy.registry import ENGINE_NAMES, build_engine, register_policy_engine
from impost.policy.rules import RulesEngine

__all__ = [
    "ACTIONS",
    "RESOURCE_TYPES",
    "WILDCARD",
    "Decision",
    "Effect",
    "IPolicyEngine",
    "NullPolicyEngine",
    "PolicyRequest",
    "PolicySource",
    "RulesEngine",
    "ENGINE_NAMES",
    "build_engine",
    "register_policy_engine",
    "validate_action",
    "validate_resource_type",
]
