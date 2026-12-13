"""JWT authentication and role dependencies for the serving API."""

from __future__ import annotations

import os
from collections.abc import Callable
from typing import Literal

import jwt
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

Role = Literal["viewer", "operator", "admin"]

_ISSUER = "traffic-mesh"
_AUDIENCE = "traffic-api"
_bearer = HTTPBearer(auto_error=False)


class Principal(BaseModel):
    sub: str
    role: Role


def get_current_principal(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
) -> Principal:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise HTTPException(
            status_code=401,
            detail="Bearer token diperlukan.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    secret = os.getenv("JWT_SECRET", "").strip()
    if len(secret.encode("utf-8")) < 32:
        raise HTTPException(
            status_code=503,
            detail="JWT secret is missing or shorter than 32 bytes",
        )

    try:
        claims = jwt.decode(
            credentials.credentials,
            secret,
            algorithms=["HS256"],
            issuer=_ISSUER,
            audience=_AUDIENCE,
            options={"require": ["sub", "role", "iss", "aud", "iat", "exp"]},
        )
    except jwt.InvalidTokenError as exc:
        raise HTTPException(
            status_code=401,
            detail="Bearer token tidak valid atau kedaluwarsa.",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    sub = claims.get("sub")
    role = claims.get("role")
    if (
        not isinstance(sub, str)
        or not sub.strip()
        or not isinstance(role, str)
        or role not in {"viewer", "operator", "admin"}
    ):
        raise HTTPException(
            status_code=401,
            detail="Claim token tidak valid.",
            headers={"WWW-Authenticate": "Bearer"},
        )

    principal = Principal(sub=sub, role=role)
    request.state.actor = principal.sub
    request.state.actor_role = principal.role
    return principal


def require_roles(*allowed_roles: Role) -> Callable[..., Principal]:
    allowed = frozenset(allowed_roles)

    def dependency(
        principal: Principal = Depends(get_current_principal),
    ) -> Principal:
        if principal.role not in allowed:
            raise HTTPException(status_code=403, detail="Role tidak memiliki akses.")
        return principal

    return dependency
