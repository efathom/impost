"""Tool sandbox policy — environment isolation for the subprocess gateway.

The ToolGateway spawns a fresh OS process per tool dispatch. What that process
can see and do is the operator's security boundary. This module centralises the
*environment* half of that boundary (the process/network/filesystem half —
seccomp, gVisor, Firecracker — is a v2 concern and Linux-specific).

Two operating modes, selected by whether ``env_allowlist`` is set:

* **Blocklist (default)** — the current behaviour: everything in the parent
  environment is passed through *except* keys matching any deny prefix
  (``IMPOST_SECRET_*`` by default). Safe for development but weak: any secret
  that doesn't happen to match a deny prefix (``AWS_SECRET_ACCESS_KEY``,
  ``DATABASE_URL``, ``OPENAI_API_KEY``, …) flows into the tool subprocess.

* **Allowlist** — only keys explicitly listed in ``env_allowlist`` are passed
  (deny prefixes still win). This is the production posture: a tool can only
  read the variables the operator whitelists. Tools that need a credential
  (e.g. ``ANTHROPIC_API_KEY``) must have it listed explicitly, so adding a new
  tool is an explicit, reviewable decision rather than an ambient leak.

The default ``env_deny_prefixes`` is deliberately narrow (``IMPOST_SECRET_``)
so the blocklist default stays byte-for-byte compatible with prior releases.
Operators tightening a deployment should set ``env_allowlist`` instead.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

DEFAULT_DENY_PREFIXES: tuple[str, ...] = ("IMPOST_SECRET_",)


class ToolSandboxPolicy(BaseModel):
    """Environment filter applied to each tool subprocess launch.

    ``env_allowlist=None`` → blocklist mode (pass everything except deny
    prefixes). ``env_allowlist`` set → allowlist mode (pass only those keys,
    minus deny prefixes).
    """

    model_config = ConfigDict(frozen=True)

    env_allowlist: frozenset[str] | None = Field(
        default=None,
        description="When set, only these environment keys are passed to the tool.",
    )
    env_deny_prefixes: tuple[str, ...] = Field(
        default=DEFAULT_DENY_PREFIXES,
        description="Keys beginning with any of these prefixes are always stripped.",
    )

    def apply(self, environ: Mapping[str, str]) -> dict[str, str]:
        """Return the filtered environment for a tool subprocess."""
        return apply_env_policy(environ, self)


def apply_env_policy(environ: Mapping[str, str], policy: ToolSandboxPolicy) -> dict[str, str]:
    """Filter ``environ`` according to ``policy`` (blocklist or allowlist mode)."""
    deny = policy.env_deny_prefixes

    def _denied(key: str) -> bool:
        return any(key.startswith(prefix) for prefix in deny)

    if policy.env_allowlist is None:
        # Blocklist mode: pass everything except the deny prefixes.
        return {k: v for k, v in environ.items() if not _denied(k)}

    # Allowlist mode: only explicitly-listed keys, minus deny prefixes.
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
    "DEFAULT_DENY_PREFIXES",
    "ToolSandboxPolicy",
    "apply_env_policy",
    "load_sandbox_policy",
]
