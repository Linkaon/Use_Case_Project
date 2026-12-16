"""Authentification (JWT ou clé d'API) et autorisation RBAC réutilisable.

Usage dans un service :

    @app.get("/v1/orders", dependencies=[Depends(require_role("admin", "analyst"))])

- 401 : jeton absent, invalide ou expiré (qui es-tu ?)
- 403 : jeton valide mais rôle insuffisant (que as-tu le droit de faire ?)
Chaque refus est écrit dans les logs (date, utilisateur, action).
"""
from __future__ import annotations

import hmac
import logging
import time
import uuid
from dataclasses import dataclass, field

import jwt
from fastapi import HTTPException, Request

from .config import env, env_int

log = logging.getLogger("market.auth")

JWT_ALGORITHM = "HS256"
JWT_ISSUER = "market-auth"
ROLES = ("admin", "catalog_manager", "analyst", "logistics", "service_account")


@dataclass
class Principal:
    sub: str
    roles: list[str] = field(default_factory=list)
    kind: str = "user"  # "user" ou "service"
    token: str | None = None  # jeton d'origine, pour le propager (dashboard -> inventory)

    def has_any(self, *roles: str) -> bool:
        return any(r in self.roles for r in roles)


class AuthError(Exception):
    def __init__(self, status: int, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


def _secret() -> str:
    return env("JWT_SECRET")


def create_token(sub: str, roles: list[str], token_type: str = "access", ttl: int | None = None) -> str:
    """Crée un JWT signé. Contient sub, roles, exp — jamais d'email ni d'adresse."""
    now = int(time.time())
    if ttl is None:
        ttl = env_int("ACCESS_TOKEN_TTL_SECONDS", 900) if token_type == "access" else env_int("REFRESH_TOKEN_TTL_SECONDS", 604800)
    payload = {
        "sub": sub,
        "roles": roles,
        "type": token_type,
        "iss": JWT_ISSUER,
        "iat": now,
        "exp": now + ttl,
        "jti": uuid.uuid4().hex,
    }
    return jwt.encode(payload, _secret(), algorithm=JWT_ALGORITHM)


def decode_token(token: str, expected_type: str = "access") -> dict:
    try:
        claims = jwt.decode(
            token, _secret(), algorithms=[JWT_ALGORITHM], issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "iss"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AuthError(401, "Jeton expiré") from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(401, "Jeton invalide") from exc
    if claims.get("type") != expected_type:
        raise AuthError(401, f"Type de jeton attendu : {expected_type}")
    return claims


def service_api_keys() -> dict[str, str]:
    """SERVICE_API_KEYS="orders-svc:clé1, catalog-svc:clé2" -> {clé: nom_du_compte}."""
    raw = env("SERVICE_API_KEYS", "")
    keys: dict[str, str] = {}
    for item in filter(None, (p.strip() for p in raw.split(","))):
        name, _, key = item.partition(":")
        if name and key:
            keys[key] = name
    return keys


def authenticate(authorization: str | None, api_key: str | None) -> Principal:
    """Identifie l'appelant à partir d'un Bearer JWT ou d'une clé d'API technique."""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization.split(" ", 1)[1].strip()
        claims = decode_token(token, "access")
        return Principal(sub=str(claims["sub"]), roles=list(claims.get("roles", [])), kind="user", token=token)
    if api_key:
        for known, name in service_api_keys().items():
            if hmac.compare_digest(known, api_key):  # comparaison à temps constant
                return Principal(sub=name, roles=["service_account"], kind="service")
        raise AuthError(401, "Clé d'API inconnue")
    raise AuthError(401, "Authentification requise (Authorization: Bearer <jeton> ou X-API-Key)")


def _deny(request: Request, status: int, detail: str, sub: str | None = None) -> HTTPException:
    log.warning(
        "access_denied",
        extra={"event": "access_denied", "status": status, "user": sub or "anonymous",
               "method": request.method, "path": request.url.path, "reason": detail},
    )
    headers = {"WWW-Authenticate": "Bearer"} if status == 401 else None
    return HTTPException(status_code=status, detail=detail, headers=headers)


def get_principal(request: Request) -> Principal:
    cached = getattr(request.state, "principal", None)
    if cached is not None:
        return cached
    try:
        principal = authenticate(request.headers.get("authorization"), request.headers.get("x-api-key"))
    except AuthError as err:
        raise _deny(request, err.status, err.detail) from err
    request.state.principal = principal
    return principal


def require_role(*roles: str, services: set[str] | None = None):
    """Dépendance FastAPI : autorise si l'appelant a l'un des rôles.

    `services` restreint en plus les comptes techniques autorisés (moindre droit) :
    ex. seul orders-svc peut réserver du stock.
    """
    allowed = set(roles)

    def dependency(request: Request) -> Principal:
        principal = get_principal(request)
        if not allowed.intersection(principal.roles):
            raise _deny(request, 403, f"Rôle insuffisant (requis : {', '.join(sorted(allowed))})", principal.sub)
        if principal.kind == "service" and services is not None and principal.sub not in services:
            raise _deny(request, 403, f"Compte technique {principal.sub} non autorisé pour cette action", principal.sub)
        return principal

    return dependency
