"""The ``policy:`` section of impost.yaml (spec §5.7).

Mirrors ``tools/sandbox.py:load_sandbox_policy``: a missing or empty section
yields defaults that reproduce impost's pre-4.4 behaviour exactly, so
upgrading without editing config is a no-op.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from impost.errors import PolicyConfigError
from impost.policy.protocol import Effect
from impost.policy.registry import is_known_engine, known_engine_names


class PolicyConfig(BaseModel):
    """Resolved policy configuration for one process."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    enabled: bool = False
    engine: str = "none"
    default_effect: Effect = Effect.allow
    refresh_interval_s: float = Field(default=60.0, gt=0.0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _coherent(self) -> PolicyConfig:
        if not math.isfinite(self.refresh_interval_s):
            raise ValueError("refresh_interval_s must be a finite positive number")
        if self.default_effect is Effect.mask:
            raise ValueError("default_effect cannot be 'mask' (reserved, see D2)")
        if not is_known_engine(self.engine):
            raise ValueError(
                f"unknown policy engine {self.engine!r}; expected one of {known_engine_names()}"
            )
        if self.enabled and self.engine == "none":
            raise ValueError("policy.enabled is true but engine is 'none'; name a real engine")
        if not self.enabled and self.engine != "none":
            raise ValueError(
                f"policy.engine is {self.engine!r} but enabled is false; "
                "set enabled: true or remove the engine"
            )
        return self


def load_policy_config(path: Path) -> PolicyConfig:
    """Load the ``policy:`` section, defaulting to disabled.

    ``enabled: true`` with no ``engine`` resolves to ``impost-rules``, since
    turning policy on and having it silently do nothing would be the worse
    surprise.
    """
    document = yaml.safe_load(path.read_text()) or {}
    if not isinstance(document, dict):
        raise PolicyConfigError(
            f"invalid config document in {path}: expected mapping, got {type(document).__name__}"
        )
    raw_section = document.get("policy")
    if raw_section is None:
        section: dict[str, Any] = {}
    elif isinstance(raw_section, dict):
        section = dict(raw_section)
    else:
        raise PolicyConfigError(
            f"invalid policy section in {path}: expected mapping, got {type(raw_section).__name__}"
        )
    if section.get("enabled") and not section.get("engine"):
        section["engine"] = "impost-rules"
    try:
        return PolicyConfig.model_validate(section)
    except ValidationError as exc:
        raise PolicyConfigError(f"invalid policy section in {path}: {exc}") from exc


__all__ = ["PolicyConfig", "load_policy_config"]
