"""verify_jwt unit tests (impost E8)."""

from __future__ import annotations

import time

import jwt
import pytest

from impost.auth import JWTVerificationError, Principal, verify_jwt

# 32+ chars to silence pyjwt's RFC 7518 §3.2 minimum-key-length warning.
_SECRET = "test-secret-key-padded-32-bytes!!"


class _HMACKeyProvider:
    """Simple HS256 key provider for tests.

    Real operators use voussoir's KeyProvider (RS256 + JWKS) or wire a
    KMS-backed impl; the HS256 path is sufficient to exercise impost's
    verify_jwt + claim-extraction logic without pulling in crypto-key
    fixtures.
    """

    def jwt_verification_key(self, *, kid: str | None = None) -> tuple[str, str]:
        return _SECRET, "HS256"


def _make_token(claims: dict[str, object]) -> str:
    return jwt.encode(claims, _SECRET, algorithm="HS256")


def test_verify_jwt_returns_principal_from_valid_token() -> None:
    token = _make_token(
        {
            "sub": "user-1",
            "iss": "impost-test",
            "aud": "impost-api",
            "exp": int(time.time()) + 3600,
            "custom": "x",
        }
    )
    p = verify_jwt(token=token, key_provider=_HMACKeyProvider())
    assert isinstance(p, Principal)
    assert p.sub == "user-1"
    assert p.iss == "impost-test"
    assert p.aud == "impost-api"
    assert p.claims["custom"] == "x"
    # Standard claims should be lifted out of the .claims dict so callers
    # don't see them twice.
    assert "sub" not in p.claims
    assert "iss" not in p.claims
    assert "aud" not in p.claims


def test_verify_jwt_rejects_expired_token() -> None:
    token = _make_token({"sub": "u", "exp": int(time.time()) - 60})
    with pytest.raises(JWTVerificationError, match="verification failed"):
        verify_jwt(token=token, key_provider=_HMACKeyProvider())


def test_verify_jwt_rejects_missing_sub() -> None:
    token = _make_token({"exp": int(time.time()) + 60})
    with pytest.raises(JWTVerificationError, match="verification failed"):
        verify_jwt(token=token, key_provider=_HMACKeyProvider())


def test_verify_jwt_rejects_bad_signature() -> None:
    token = jwt.encode(
        {"sub": "u", "exp": int(time.time()) + 60},
        # 32+ chars: matches the _SECRET length so the warning is suppressed
        # while still being a different secret so verification fails.
        "wrong-secret-padded-to-32-bytes!!",
        algorithm="HS256",
    )
    with pytest.raises(JWTVerificationError, match="verification failed"):
        verify_jwt(token=token, key_provider=_HMACKeyProvider())


def test_verify_jwt_rejects_malformed_header() -> None:
    with pytest.raises(JWTVerificationError, match="malformed JWT header"):
        verify_jwt(token="not.a.token", key_provider=_HMACKeyProvider())


def test_verify_jwt_accepts_list_audience() -> None:
    """RFC 7519 §4.1.3 allows ``aud`` as a JSON array. Verify Principal carries the list."""
    token = _make_token(
        {
            "sub": "user-1",
            "aud": ["api-a", "api-b"],
            "exp": int(time.time()) + 3600,
        }
    )
    p = verify_jwt(token=token, key_provider=_HMACKeyProvider())
    assert p.aud == ["api-a", "api-b"]
