"""orders-api (:8001) — commandes. Schéma PostgreSQL `orders`. Orchestre catalogue, stock et paiement."""
from __future__ import annotations

import logging
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from market_common.auth import Principal, require_role
from market_common.config import env
from market_common.db import make_pool
from market_common.kafka import EventPublisher
from market_common.observability import load_contract, setup_observability
from market_common.resilience import BulkheadFullError, CircuitOpenError, ResilientClient, UpstreamError
from pydantic import BaseModel, Field

from orders_svc.saga import FAILED, INSUFFICIENT, NOT_FOUND, OK, SUCCEEDED, UNAVAILABLE, OrderDraft, run_saga

log = logging.getLogger("orders")
TOPIC = "orders-events"
DOWN = (CircuitOpenError, BulkheadFullError, UpstreamError)
READERS = ("admin", "analyst", "logistics", "service_account")

pool = make_pool()
events = EventPublisher()
clients: dict[str, ResilientClient] = {}


@asynccontextmanager
async def lifespan(_: FastAPI):
    headers = {"X-API-Key": env("ORDERS_API_KEY")}  # compte technique orders-svc
    clients["catalog"] = ResilientClient("catalog", env("CATALOG_URL"), headers=headers)
    clients["inventory"] = ResilientClient("inventory", env("INVENTORY_URL"), headers=headers)
    clients["payments"] = ResilientClient("payments", env("PAYMENTS_URL"), headers=headers,
                                          timeout=2.0, failure_threshold=5, recovery_timeout=15)
    await pool.open(wait=True, timeout=60)
    await events.start()
    yield
    await events.stop()
    for c in clients.values():
        await c.aclose()
    await pool.close()


app = FastAPI(title="Market Orders API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "orders-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))


class ItemIn(BaseModel):
    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0, le=100)


class OrderCreate(BaseModel):
    customer_id: int = Field(gt=0)
    items: list[ItemIn] = Field(min_length=1, max_length=50)


class CustomerIn(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(min_length=3, max_length=200, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class StatusUpdate(BaseModel):
    status: Literal["PREPARING", "DELIVERED"]


ALLOWED = {"PREPARING": "PAID", "DELIVERED": "PREPARING"}  # nouveau statut -> statut précédent requis
ORDER_COLS = """o.id, o.customer_id, c.name AS customer_name, o.status, o.failure_reason,
                o.total_cents, o.channel, o.created_at, o.updated_at"""
# Canal de vente déduit de l'appelant authentifié (jamais fourni par le client) :
# la boutique passe par le compte technique shop-svc, le simulateur par le sien, un humain = back-office.
CHANNELS = {"shop-svc": "boutique", "simulator": "simulateur"}


def channel_of(who: Principal) -> str:
    return CHANNELS.get(who.sub, "simulateur") if who.kind == "service" else "back-office"


def _ref(row: dict) -> dict:
    row["reference"] = f"MKT-{row['id']:06d}"
    return row


# --------------------------------------------------------------------------
#  Appels aux autres services (via leurs API uniquement)
# --------------------------------------------------------------------------
PRODUCTS_QUERY = "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId name priceCents status } }"


async def fetch_products(ids: list[int]) -> dict[int, dict]:
    response = await clients["catalog"].request(
        "POST", "/v1/graphql", json={"query": PRODUCTS_QUERY, "variables": {"ids": ids}})
    payload = response.json()
    if payload.get("errors"):
        raise UpstreamError(f"catalog: {payload['errors'][0].get('message')}")
    return {p["productId"]: p for p in payload["data"]["productsByIds"]}


class RemoteDeps:
    async def reserve(self, order_id: int, items: list[dict]) -> str:
        body = {"order_id": order_id, "items": [{"product_id": i["product_id"], "quantity": i["quantity"]} for i in items]}
        try:
            r = await clients["inventory"].request("POST", "/v1/stock/reserve", json=body)
        except DOWN:
            return UNAVAILABLE
        return {200: OK, 409: INSUFFICIENT, 404: NOT_FOUND}.get(r.status_code, UNAVAILABLE)

    async def release(self, order_id: int) -> bool:
        try:
            r = await clients["inventory"].request("POST", "/v1/stock/release", json={"order_id": order_id})
            return r.status_code == 200
        except DOWN:
            return False

    async def pay(self, order_id: int, amount_cents: int, key: str) -> tuple[str, str | None]:
        try:
            r = await clients["payments"].request(
                "POST", "/v1/payments", json={"order_id": order_id, "amount_cents": amount_cents},
                headers={"Idempotency-Key": key})
        except DOWN:
            return UNAVAILABLE, None
        if r.status_code in (200, 201):
            body = r.json()
            return (SUCCEEDED, None) if body["status"] == SUCCEEDED else (FAILED, body.get("reason"))
        return UNAVAILABLE, None


# --------------------------------------------------------------------------
#  Endpoints
# --------------------------------------------------------------------------
async def _load_order(conn, order_id: int) -> dict | None:
    row = await (await conn.execute(
        f"SELECT {ORDER_COLS} FROM orders o JOIN customers c ON c.id = o.customer_id WHERE o.id=%s",
        (order_id,))).fetchone()
    if not row:
        return None
    row["items"] = await (await conn.execute(
        "SELECT product_id, quantity, unit_price_cents FROM order_items WHERE order_id=%s ORDER BY product_id",
        (order_id,))).fetchall()
    return _ref(row)


@app.get("/v1/orders", dependencies=[Depends(require_role(*READERS))])
async def list_orders(limit: int = 50, offset: int = 0, status: str | None = None,
                      customer_id: int | None = None, channel: str | None = None) -> dict:
    limit = max(1, min(limit, 200))
    sql = f"SELECT {ORDER_COLS} FROM orders o JOIN customers c ON c.id = o.customer_id WHERE true"
    params: list = []
    if status:
        sql += " AND o.status = %s"
        params.append(status)
    if customer_id:
        sql += " AND o.customer_id = %s"
        params.append(customer_id)
    if channel:
        sql += " AND o.channel = %s"
        params.append(channel)
    sql += " ORDER BY o.created_at DESC LIMIT %s OFFSET %s"
    params += [limit, max(offset, 0)]
    async with pool.connection() as conn:
        rows = await (await conn.execute(sql, params)).fetchall()
    return {"items": [_ref(r) for r in rows], "limit": limit, "offset": offset}


@app.get("/v1/orders/{order_id}", dependencies=[Depends(require_role(*READERS))])
async def get_order(order_id: int) -> dict:
    async with pool.connection() as conn:
        order = await _load_order(conn, order_id)
    if not order:
        raise HTTPException(404, "Commande inconnue")
    try:  # pas de jointure entre services : les noms viennent de l'API catalogue
        products = await fetch_products([i["product_id"] for i in order["items"]])
    except DOWN:
        products = {}  # mode dégradé : la commande s'affiche quand même
    for item in order["items"]:
        item["product_name"] = products.get(item["product_id"], {}).get("name")
    return order


@app.post("/v1/orders", status_code=201)
async def create_order(body: OrderCreate, response: Response,
                       idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=100),
                       who: Principal = Depends(require_role("admin", "service_account"))) -> dict:
    key = idempotency_key or f"auto-{uuid.uuid4()}"
    channel = channel_of(who)

    async with pool.connection() as conn:
        replay = await (await conn.execute("SELECT order_id FROM idempotency_keys WHERE key=%s", (key,))).fetchone()
        if replay:
            response.status_code = 200
            return await _load_order(conn, replay["order_id"])
        if not await (await conn.execute("SELECT 1 FROM customers WHERE id=%s", (body.customer_id,))).fetchone():
            raise HTTPException(422, "Client inconnu")

    # Étape 1 de la saga : prix et existence des produits (lien applicatif product_id)
    quantities: dict[int, int] = {}
    for it in body.items:
        quantities[it.product_id] = quantities.get(it.product_id, 0) + it.quantity
    try:
        products = await fetch_products(sorted(quantities))
    except DOWN as exc:
        raise HTTPException(503, "Catalogue indisponible, réessayez plus tard") from exc
    missing = [pid for pid in quantities if pid not in products or products[pid]["status"] != "active"]
    if missing:
        raise HTTPException(422, f"Produits inconnus ou inactifs : {missing}")
    items = [{"product_id": pid, "quantity": q, "unit_price_cents": products[pid]["priceCents"]}
             for pid, q in sorted(quantities.items())]
    total = sum(i["quantity"] * i["unit_price_cents"] for i in items)

    # Transaction ACID : commande + lignes + clé d'idempotence, tout ou rien
    async with pool.connection() as conn:
        try:
            async with conn.transaction():
                order = await (await conn.execute(
                    """INSERT INTO orders (customer_id, status, total_cents, channel)
                       VALUES (%s, 'PENDING', %s, %s) RETURNING id, created_at""",
                    (body.customer_id, total, channel))).fetchone()
                for i in items:
                    await conn.execute(
                        """INSERT INTO order_items (order_id, order_created_at, product_id, quantity, unit_price_cents)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (order["id"], order["created_at"], i["product_id"], i["quantity"], i["unit_price_cents"]))
                await conn.execute(
                    "INSERT INTO idempotency_keys (key, order_id, order_created_at) VALUES (%s, %s, %s)",
                    (key, order["id"], order["created_at"]))
        except psycopg.errors.UniqueViolation:  # même clé reçue deux fois en parallèle
            replay = await (await conn.execute("SELECT order_id FROM idempotency_keys WHERE key=%s", (key,))).fetchone()
            response.status_code = 200
            return await _load_order(conn, replay["order_id"])

    order_id, created_at = order["id"], order["created_at"]
    await events.publish(TOPIC, order_id, {
        "event_id": f"order_created-{order_id}", "type": "order_created", "order_id": order_id,
        "customer_id": body.customer_id, "total_cents": total, "items": items, "channel": channel})

    async def set_status(status: str, reason: str | None) -> None:
        async with pool.connection() as conn:
            await conn.execute(
                "UPDATE orders SET status=%s, failure_reason=%s, updated_at=now() WHERE id=%s AND created_at=%s",
                (status, reason, order_id, created_at))

    async def publish(event_type: str, payload: dict) -> None:
        await events.publish(TOPIC, order_id, {"event_id": f"{event_type}-{order_id}", "type": event_type, **payload})

    await run_saga(OrderDraft(order_id, total, items, key), RemoteDeps(), set_status, publish)
    log.info("order_created", extra={"event": "order", "order_id": order_id, "user": who.sub, "channel": channel})
    async with pool.connection() as conn:
        return await _load_order(conn, order_id)


@app.patch("/v1/orders/{order_id}/status", dependencies=[Depends(require_role("admin", "service_account"))])
async def update_status(order_id: int, body: StatusUpdate) -> dict:
    async with pool.connection() as conn:
        row = await (await conn.execute(
            "UPDATE orders SET status=%s, updated_at=now() WHERE id=%s AND status=%s RETURNING id",
            (body.status, order_id, ALLOWED[body.status]))).fetchone()
        if not row:
            exists = await (await conn.execute("SELECT status FROM orders WHERE id=%s", (order_id,))).fetchone()
            if not exists:
                raise HTTPException(404, "Commande inconnue")
            raise HTTPException(409, f"Transition interdite : {exists['status']} -> {body.status}")
        await conn.commit()
        order = await _load_order(conn, order_id)
    await events.publish(TOPIC, order_id, {"event_id": f"order_{body.status.lower()}-{order_id}",
                                           "type": f"order_{body.status.lower()}", "order_id": order_id,
                                           "total_cents": order["total_cents"]})
    return order


@app.get("/v1/customers", dependencies=[Depends(require_role("admin", "analyst", "service_account"))])
async def customers() -> list[dict]:
    async with pool.connection() as conn:
        return await (await conn.execute("SELECT id, name FROM customers ORDER BY id")).fetchall()


@app.post("/v1/customers", dependencies=[Depends(require_role("admin", "service_account", services={"shop-svc"}))])
async def upsert_customer(body: CustomerIn, response: Response) -> dict:
    """Client de la boutique (achat sans compte) : retrouvé par email, créé sinon. 201 si créé, 200 sinon."""
    email = body.email.strip().lower()
    async with pool.connection() as conn:
        row = await (await conn.execute(
            """INSERT INTO customers (name, email) VALUES (%s, %s)
               ON CONFLICT (email) DO NOTHING RETURNING id, name""", (body.name.strip(), email))).fetchone()
        if row:
            response.status_code = 201
            return row
        return await (await conn.execute("SELECT id, name FROM customers WHERE email=%s", (email,))).fetchone()
