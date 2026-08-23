"""policy: section of impost.yaml (spec §5.7)."""

from __future__ import annotations

from pathlib import Path

import pytest

from impost.errors import PolicyConfigError
from impost.policy import Effect
from impost.policy.config import PolicyConfig, load_policy_config


def _write(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "impost.yaml"
    path.write_text(body)
    return path


def test_missing_section_disables_policy(tmp_path: Path) -> None:
    """Upgrading without touching config must change nothing."""
    config = load_policy_config(_write(tmp_path, "agents: []\n"))
    assert config == PolicyConfig(
        enabled=False, engine="none", default_effect=Effect.allow, refresh_interval_s=60.0
    )


def test_empty_file_disables_policy(tmp_path: Path) -> None:
    assert load_policy_config(_write(tmp_path, "")).enabled is False


def test_enabled_section_defaults_to_rules_engine_and_allow(tmp_path: Path) -> None:
    config = load_policy_config(_write(tmp_path, "policy:\n  enabled: true\n"))
    assert config.enabled is True
    assert config.engine == "impost-rules"
    assert config.default_effect is Effect.allow


def test_default_effect_deny_is_accepted(tmp_path: Path) -> None:
    body = "policy:\n  enabled: true\n  default_effect: deny\n"
    assert load_policy_config(_write(tmp_path, body)).default_effect is Effect.deny


def test_mask_is_rejected_as_a_default_effect(tmp_path: Path) -> None:
    """D2: mask is reserved and cannot be a default."""
    body = "policy:\n  enabled: true\n  default_effect: mask\n"
    with pytest.raises(PolicyConfigError, match="default_effect"):
        load_policy_config(_write(tmp_path, body))


def test_unknown_engine_is_rejected_at_config_load(tmp_path: Path) -> None:
    body = "policy:\n  enabled: true\n  engine: cedar\n"
    with pytest.raises(PolicyConfigError, match="unknown policy engine 'cedar'"):
        load_policy_config(_write(tmp_path, body))


def test_unknown_key_is_rejected(tmp_path: Path) -> None:
    body = "policy:\n  enabled: true\n  refresh_interval: 30\n"
    with pytest.raises(PolicyConfigError):
        load_policy_config(_write(tmp_path, body))


def test_non_positive_refresh_interval_is_rejected(tmp_path: Path) -> None:
    body = "policy:\n  enabled: true\n  refresh_interval_s: 0\n"
    with pytest.raises(PolicyConfigError):
        load_policy_config(_write(tmp_path, body))


def test_disabled_config_may_not_name_a_real_engine(tmp_path: Path) -> None:
    """enabled:false with engine:impost-rules is contradictory — fail loudly."""
    body = "policy:\n  enabled: false\n  engine: impost-rules\n"
    with pytest.raises(PolicyConfigError, match="enabled: true"):
        load_policy_config(_write(tmp_path, body))
