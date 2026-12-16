"""auth-api (:8005) — émet les JWT, vérifie les jetons pour la gateway, gère utilisateurs et rôles."""
from __future__ import annotations

import asyncio
import logging
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path

import bcrypt
import psycopg
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from market_common.auth import AuthError, Principal, authenticate, create_token, decode_token, get_principal, require_role
from market_common.config import env_int
from market_common.db import make_pool
from market_common.observability import load_contract, setup_observability
from pydantic import BaseModel, Field

log = logging.getLogger("auth")
pool = make_pool()
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+$")

SEED_USERS = [  # (email, variable du mot de passe, rôle)
    ("admin@market.local", "SEED_ADMIN_PASSWORD", "admin"),
    ("catalog@market.local", "SEED_CATALOG_PASSWORD", "catalog_manager"),
    ("analyst@market.local", "SEED_ANALYST_PASSWORD", "analyst"),
    ("logistics@market.local", "SEED_LOGISTICS_PASSWORD", "logistics"),
]


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt(rounds=12)).decode()


def check_password(password: str, hashed: str) -> bool:
    return bcrypt.checkpw(password.encode(), hashed.encode())


async def seed_users() -> None:
    """Crée les comptes de démo s'ils n'existent pas (mots de passe lus dans .env)."""
    async with pool.connection() as conn:
        for email, var, role in SEED_USERS:
            password = os.getenv(var)
            if not password:
                continue
            row = await (await conn.execute("SELECT id FROM users WHERE email=%s", (email,))).fetchone()
            if row:
                continue
            hashed = await asyncio.to_thread(hash_password, password)
            user = await (await conn.execute(
                "INSERT INTO users (email, password_hash) VALUES (%s, %s) RETURNING id", (email, hashed))).fetchone()
            await conn.execute(
                "INSERT INTO user_roles (user_id, role_id) SELECT %s, id FROM roles WHERE name=%s", (user["id"], role))
            log.info("Compte de démo créé", extra={"email": email, "role": role})
        await conn.commit()


@asynccontextmanager
async def lifespan(_: FastAPI):
    await pool.open(wait=True, timeout=60)
    for attempt in range(10):
        try:
            await seed_users()
            break
        except psycopg.OperationalError:
            await asyncio.sleep(2 + attempt)
    yield
    await pool.close()


app = FastAPI(title="Market Auth API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "auth-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))


class LoginRequest(BaseModel):
    email: str = Field(max_length=200)
    password: str = Field(max_length=200)


class RefreshRequest(BaseModel):
    refresh_token: str


class UserCreate(BaseModel):
    email: str = Field(max_length=200)
    password: str = Field(min_length=8, max_length=200)
    roles: list[str] = Field(min_length=1)


class RoleCreate(BaseModel):
    name: str = Field(pattern=r"^[a-z_]{3,40}$")
    description: str | None = None


async def _user_roles(conn, user_id: int) -> list[str]:
    rows = await (await conn.execute(
        "SELECT r.name FROM user_roles ur JOIN roles r ON r.id = ur.role_id WHERE ur.user_id=%s ORDER BY r.name",
        (user_id,))).fetchall()
    return [r["name"] for r in rows]


def _tokens(sub: str, roles: list[str]) -> dict:
    return {
        "access_token": create_token(sub, roles, "access"),
        "refresh_token": create_token(sub, roles, "refresh"),
        "token_type": "bearer",
        "expires_in": env_int("ACCESS_TOKEN_TTL_SECONDS", 900),
        "roles": roles,
    }


@app.post("/v1/auth/login")
async def login(body: LoginRequest, request: Request) -> dict:
    async with pool.connection() as conn:
        user = await (await conn.execute(
            "SELECT id, password_hash, is_active FROM users WHERE email=%s", (body.email.lower(),))).fetchone()
        valid = bool(user) and user["is_active"] and await asyncio.to_thread(
            check_password, body.password, user["password_hash"])
        if not valid:
            log.warning("login_failed", extra={"event": "access_denied", "status": 401, "user": body.email,
                                                "method": "POST", "path": request.url.path})
            raise HTTPException(401, "Identifiant ou mot de passe incorrect")
        roles = await _user_roles(conn, user["id"])
    log.info("login_ok", extra={"event": "login", "user": str(user["id"]), "roles": roles})
    return _tokens(str(user["id"]), roles)


@app.post("/v1/auth/refresh")
async def refresh(body: RefreshRequest) -> dict:
    try:
        claims = decode_token(body.refresh_token, "refresh")
    except AuthError as err:
        raise HTTPException(401, err.detail) from err
    async with pool.connection() as conn:  # rôles relus en base : un retrait de rôle est pris en compte
        user = await (await conn.execute("SELECT id, is_active FROM users WHERE id=%s", (int(claims["sub"]),))).fetchone()
        if not user or not user["is_active"]:
            raise HTTPException(401, "Utilisateur désactivé")
        roles = await _user_roles(conn, user["id"])
    return _tokens(claims["sub"], roles)


@app.get("/v1/auth/verify")
def verify(request: Request) -> Response:
    """Appelé par NGINX (auth_request) pour chaque requête protégée."""
    try:
        principal = authenticate(request.headers.get("authorization"), request.headers.get("x-api-key"))
    except AuthError as err:
        log.warning("gateway_denied", extra={"event": "access_denied", "status": 401, "user": "anonymous",
                                             "path": request.headers.get("x-original-uri"), "reason": err.detail})
        return Response(status_code=401)
    return Response(status_code=200, headers={"X-Auth-Sub": principal.sub, "X-Auth-Roles": ",".join(principal.roles)})


@app.get("/v1/auth/me")
def me(principal: Principal = Depends(get_principal)) -> dict:
    return {"sub": principal.sub, "roles": principal.roles, "kind": principal.kind}


@app.get("/v1/admin/users", dependencies=[Depends(require_role("admin"))])
async def list_users() -> list[dict]:
    async with pool.connection() as conn:
        rows = await (await conn.execute(
            """SELECT u.id, u.email, u.is_active, COALESCE(array_agg(r.name ORDER BY r.name)
                      FILTER (WHERE r.name IS NOT NULL), '{}') AS roles
                 FROM users u LEFT JOIN user_roles ur ON ur.user_id = u.id LEFT JOIN roles r ON r.id = ur.role_id
                GROUP BY u.id ORDER BY u.id""")).fetchall()
    return rows


@app.post("/v1/admin/users", status_code=201)
async def create_user(body: UserCreate, admin: Principal = Depends(require_role("admin"))) -> dict:
    if not EMAIL_RE.match(body.email):
        raise HTTPException(422, "Email invalide")
    hashed = await asyncio.to_thread(hash_password, body.password)
    async with pool.connection() as conn:
        known = await (await conn.execute("SELECT id, name FROM roles WHERE name = ANY(%s)", (body.roles,))).fetchall()
        if len(known) != len(set(body.roles)):
            raise HTTPException(422, "Rôle inconnu")
        try:
            user = await (await conn.execute(
                "INSERT INTO users (email, password_hash) VALUES (%s, %s) RETURNING id, email, is_active",
                (body.email.lower(), hashed))).fetchone()
        except psycopg.errors.UniqueViolation as exc:
            raise HTTPException(409, "Email déjà utilisé") from exc
        for role in known:
            await conn.execute("INSERT INTO user_roles (user_id, role_id) VALUES (%s, %s)", (user["id"], role["id"]))
        await conn.commit()
    log.info("user_created", extra={"event": "admin_action", "user": admin.sub, "target": user["id"], "roles": body.roles})
    return {**user, "roles": sorted(body.roles)}


@app.get("/v1/admin/roles", dependencies=[Depends(require_role("admin"))])
async def list_roles() -> list[dict]:
    async with pool.connection() as conn:
        return await (await conn.execute("SELECT id, name, description FROM roles ORDER BY id")).fetchall()


@app.post("/v1/admin/roles", status_code=201)
async def create_role(body: RoleCreate, admin: Principal = Depends(require_role("admin"))) -> dict:
    async with pool.connection() as conn:
        try:
            role = await (await conn.execute(
                "INSERT INTO roles (name, description) VALUES (%s, %s) RETURNING id, name, description",
                (body.name, body.description))).fetchone()
        except psycopg.errors.UniqueViolation as exc:
            raise HTTPException(409, "Rôle déjà existant") from exc
        await conn.commit()
    log.info("role_created", extra={"event": "admin_action", "user": admin.sub, "role": body.name})
    return role
