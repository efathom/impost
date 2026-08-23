"""FastAPI auth dependency — extract + verify Bearer JWT (impost E8).

Three modes set at app startup by ``init_auth``:

- ``key_provider=None`` (default): dev mode. Every request resolves to
  the anonymous Principal regardless of the Authorization header.
  POST /threads rejects ``principal`` in the body (422) — without a
  configured key_provider there's no enforcement to back ownership, so
  attaching one would be a lie.
- ``key_provider`` set + ``strict=False``: tokens are verified when
  present; a missing token still resolves to anonymous. Principal-owned
  threads created previously will 403 anonymous requests at run-create
  (the ownership check has no carve-out for anonymous).
- ``key_provider`` set + ``strict=True``: missing token → 401. Invalid
  token → 401. Use this when every endpoint must have an identity.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Header, HTTPException, status

from impost.auth import (
    ANONYMOUS_PRINCIPAL_SUB,
    IKeyProvider,
    JWTVerificationError,
    Principal,
    verify_jwt,
)

_key_provider: IKeyProvider | None = None
_strict: bool = False

_ANONYMOUS_PRINCIPAL = Principal(sub=ANONYMOUS_PRINCIPAL_SUB)


def init_auth(*, key_provider: IKeyProvider | None, strict: bool = False) -> None:
    """Configure auth at app startup.

    See module docstring for the three operating modes. Idempotent —
    calling again replaces the previous configuration (this is the
    intended behaviour for tests that build multiple apps).
    """
    global _key_provider, _strict
    _key_provider = key_provider
    _strict = strict


def reset_auth_for_tests() -> None:
    """Test-only: clear module state back to anonymous defaults."""
    global _key_provider, _strict
    _key_provider = None
    _strict = False


def is_auth_configured() -> bool:
    """True iff ``init_auth`` was called with a non-None ``key_provider``.

    Used by route handlers to forbid policy decisions (e.g. attaching a
    principal to a thread) that have no enforcement when auth is off.
    """
    return _key_provider is not None


async def current_principal(
    authorization: Annotated[str | None, Header()] = None,
) -> Principal:
    """Resolve the request's Principal from the Authorization header.

    Returns the anonymous Principal in dev mode (no key_provider) OR
    when a token is absent and ``strict_auth`` is False. Raises 401 on
    invalid tokens, missing tokens in strict mode, or unsupported
    auth schemes.
    """
    if _key_provider is None:
        return _ANONYMOUS_PRINCIPAL

    if authorization is None:
        if _strict:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="missing Authorization header",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return _ANONYMOUS_PRINCIPAL

    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=f"unsupported auth scheme {scheme!r}; expected Bearer",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        return verify_jwt(token=token, key_provider=_key_provider)
    except JWTVerificationError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(exc),
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc


CurrentPrincipal = Annotated[Principal, Depends(current_principal)]
