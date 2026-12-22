"""Tool sandbox policy — environment isolation for the subprocess gateway.

The ToolGateway spawns a fresh OS process per tool dispatch. What that process
can see and do is the operator's security boundary. This module centralises the
*environment* half of that boundary (the process/network/filesystem half —
seccomp, gVisor, Firecracker — is a v2 concern and Linux-specific).

Two operating modes, selected by whether ``env_allowlist`` is set:

* **Blocklist (default)** — the current behaviour: everything in the parent
  environment is passed through *except* secret-like keys: deny prefixes
  (``IMPOST_SECRET_*``, ``AWS_*``), deny suffixes (``*_KEY``, ``*_SECRET``,
  ``*_TOKEN``, ``*_PASSWORD``), and deny exact names (``DATABASE_URL``).
  Catches the common exfiltration vectors (``AWS_SECRET_ACCESS_KEY``,
  ``OPENAI_API_KEY``, ``DATABASE_URL``, …) without operator configuration.

* **Allowlist** — only keys explicitly listed in ``env_allowlist`` are passed
  (deny rules still win). This is the production posture: a tool can only
  read the variables the operator whitelists. Tools that need a credential
  (e.g. ``ANTHROPIC_API_KEY``) must have it listed explicitly, so adding a new
  tool is an explicit, reviewable decision rather than an ambient leak.
  Operators must also list runtime essentials (``PATH``, ``PYTHONPATH``) or
  the subprocess cannot start its interpreter or import the tool module.

Per-tool policies: ``policies`` maps a dispatch tool name to its own
``ToolSandboxPolicy``; the gateway uses it instead of the global policy.
Unlisted tools fall back to the global one.


The default ``env_deny_prefixes`` is deliberately narrow (``IMPOST_SECRET_``)
so the blocklist default stays byte-for-byte compatible with prior releases.
Operators tightening a deployment should set ``env_allowlist`` instead.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

DEFAULT_DENY_PREFIXES: tuple[str, ...] = ("IMPOST_SECRET_", "AWS_")
DEFAULT_DENY_SUFFIXES: tuple[str, ...] = ("_KEY", "_SECRET", "_TOKEN", "_PASSWORD", "_DSN")
DEFAULT_DENY_EXACT: frozenset[str] = frozenset(
    {
        "DATABASE_URL",
        "IMPOST_DSN",
        "PGPASSWORD",
        "MYSQL_PWD",
        "REDIS_URL",
        "SSH_AUTH_SOCK",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "KUBECONFIG",
        "LD_PRELOAD",
        "DYLD_INSERT_LIBRARIES",
    }
)


class ToolSandboxPolicy(BaseModel):
    """Environment filter applied to each tool subprocess launch.

    ``env_allowlist=None`` → blocklist mode (pass everything except deny
    rules). ``env_allowlist`` set → allowlist mode (pass only those keys,
    minus deny prefixes/exact rules and any explicitly-configured deny
    suffixes).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    env_allowlist: frozenset[str] | None = Field(
        default=None,
        description="When set, only these environment keys are passed to the tool.",
    )
    env_deny_prefixes: tuple[str, ...] = Field(
        default=DEFAULT_DENY_PREFIXES,
        description="Keys beginning with any of these prefixes are always stripped.",
    )
    env_deny_suffixes: tuple[str, ...] = Field(
        default=DEFAULT_DENY_SUFFIXES,
        description="Keys ending with any of these suffixes are stripped in blocklist mode "
        "(or in allowlist mode when explicitly configured).",
    )
    env_deny_exact: frozenset[str] = Field(
        default=DEFAULT_DENY_EXACT,
        description="These exact keys are always stripped.",
    )
    policies: dict[str, ToolSandboxPolicy] = Field(
        default_factory=dict,
        description="Per-tool overrides keyed by dispatch tool name.",
    )

    def apply(self, environ: Mapping[str, str]) -> dict[str, str]:
        """Return the filtered environment for a tool subprocess."""
        return apply_env_policy(environ, self)


def apply_env_policy(environ: Mapping[str, str], policy: ToolSandboxPolicy) -> dict[str, str]:
    """Filter ``environ`` according to ``policy`` (blocklist or allowlist mode).

    Deny matching is case-insensitive so lowercase variants (e.g.
    ``database_url``, ``aws_secret_access_key``) cannot bypass the blocklist.
    In allowlist mode, ``env_deny_prefixes`` and ``env_deny_exact`` always win;
    broad ``DEFAULT_DENY_SUFFIXES`` only strip allowlisted keys when the
    operator explicitly configured ``env_deny_suffixes``, so an operator can
    safely allowlist a tool-specific credential like ``ANTHROPIC_API_KEY``.
    """
    prefixes = tuple(p.upper() for p in policy.env_deny_prefixes)
    exact = frozenset(e.upper() for e in policy.env_deny_exact)
    enforce_suffixes = (
        policy.env_allowlist is None or "env_deny_suffixes" in policy.model_fields_set
    )
    suffixes = tuple(s.upper() for s in policy.env_deny_suffixes) if enforce_suffixes else ()

    def _denied(key: str) -> bool:
        upper = key.upper()
        return (
            upper in exact
            or any(upper.startswith(prefix) for prefix in prefixes)
            or any(upper.endswith(suffix) for suffix in suffixes)
        )

    if policy.env_allowlist is None:
        # Blocklist mode: pass everything except denied keys.
        return {k: v for k, v in environ.items() if not _denied(k)}

    # Allowlist mode: only explicitly-listed keys, minus denied keys.
    allow = policy.env_allowlist
    return {k: v for k, v in environ.items() if k in allow and not _denied(k)}


def load_sandbox_policy(path: Path) -> ToolSandboxPolicy:
    """Load a ``ToolSandboxPolicy`` from an impost.yaml ``tool_sandbox`` section.

    A missing or empty section yields the default blocklist policy. Example:

    .. code-block:: yaml

        tool_sandbox:
          env_allowlist: [PATH, HOME, LANG, TMPDIR]
          env_deny_prefixes: [IMPOST_SECRET_]
    """
    doc = yaml.safe_load(path.read_text()) or {}
    section = doc.get("tool_sandbox") or {}
    return ToolSandboxPolicy.model_validate(section)


__all__ = [
    "DEFAULT_DENY_EXACT",
    "DEFAULT_DENY_PREFIXES",
    "DEFAULT_DENY_SUFFIXES",
    "ToolSandboxPolicy",
    "apply_env_policy",
    "load_sandbox_policy",
]
