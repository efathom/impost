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

from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status

from impost.auth import (
    ANONYMOUS_PRINCIPAL_SUB,
    IKeyProvider,
    JWTVerificationError,
    Principal,
    verify_jwt,
)

_UNSET: Any = object()
_key_provider: IKeyProvider | None = None
_strict: bool = False

_ANONYMOUS_PRINCIPAL = Principal(sub=ANONYMOUS_PRINCIPAL_SUB)


def configure_app_auth(
    app: FastAPI, *, key_provider: IKeyProvider | None, strict: bool = False
) -> None:
    """Bind auth settings directly onto ``app.state``.

    Called eagerly from ``create_app`` so auth enforcement is active even if
    the app is mounted as a Starlette sub-app whose lifespan is not invoked,
    and so multiple apps in the same process cannot clobber each other's
    configuration.
    """
    app.state.impost_key_provider = key_provider
    app.state.impost_strict_auth = strict


def init_auth(*, key_provider: IKeyProvider | None, strict: bool = False) -> None:
    """Configure fallback module-level auth state (backward compat / tests)."""
    global _key_provider, _strict
    _key_provider = key_provider
    _strict = strict


def reset_auth_for_tests() -> None:
    """Test-only: clear module state back to anonymous defaults."""
    global _key_provider, _strict
    _key_provider = None
    _strict = False


def _resolve_auth_settings(request: Request | None) -> tuple[IKeyProvider | None, bool]:
    if request is not None:
        kp = getattr(request.app.state, "impost_key_provider", _UNSET)
        if kp is not _UNSET:
            strict = bool(getattr(request.app.state, "impost_strict_auth", False))
            return kp, strict
    return _key_provider, _strict


def is_auth_configured(request: Request | None = None) -> bool:
    """True iff a non-None ``key_provider`` is configured for the active app."""
    kp, _ = _resolve_auth_settings(request)
    return kp is not None


def is_authenticated_request(request: Request) -> bool:
    """True iff the current request presented a verified JWT bearer token."""
    return bool(getattr(request.state, "impost_authenticated", False))


async def current_principal(
    request: Request,
    authorization: Annotated[str | None, Header()] = None,
) -> Principal:
    """Resolve the request's Principal from the Authorization header.

    Returns the anonymous Principal in dev mode (no key_provider) OR
    when a token is absent and ``strict_auth`` is False. Raises 401 on
    invalid tokens, missing tokens in strict mode, or unsupported
    auth schemes.
    """
    key_provider, strict = _resolve_auth_settings(request)
    request.state.impost_authenticated = False

    if key_provider is None:
        return _ANONYMOUS_PRINCIPAL

    if authorization is None:
        if strict:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="missing Authorization header",
                headers={"WWW-Authenticate": "Bearer"},
            )
        return _ANONYMOUS_PRINCIPAL

    parts = authorization.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid Authorization header; expected Bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = parts[1].strip()

    try:
        principal = verify_jwt(token=token, key_provider=key_provider)
    except JWTVerificationError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(exc),
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    request.state.impost_authenticated = True
    return principal


CurrentPrincipal = Annotated[Principal, Depends(current_principal)]
