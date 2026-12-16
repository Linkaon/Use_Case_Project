"""shop-api (:8007) — boutique en ligne publique (achat sans compte).

Seul service exposé SANS jeton utilisateur : la gateway le protège par une limitation de débit stricte.
Il ne possède aucune donnée : il appelle les autres services avec SON compte technique `shop-svc`
(clé d'API, moindre droit) :
  - catalogue (GraphQL)        -> produits actifs, prix et stock affichés ;
  - orders-api (REST)          -> client (retrouvé par email) puis commande -> saga stock + paiement ;
  - Kafka clickstream-events   -> navigation du visiteur (vues, ajouts au panier, checkout).
Une commande passée ici suit donc exactement le même chemin que les autres : elle alimente Kafka,
Spark Streaming, les KPI, les alertes, le stock, la zone gold et donc tous les graphiques.
"""
from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Header, HTTPException, Response
from market_common.config import env
from market_common.kafka import EventPublisher
from market_common.observability import load_contract, setup_observability
from market_common.resilience import BulkheadFullError, CircuitOpenError, ResilientClient, UpstreamError
from prometheus_client import Counter
from pydantic import BaseModel, Field

log = logging.getLogger("shop")
DOWN = (CircuitOpenError, BulkheadFullError, UpstreamError)
CLICK_TOPIC = "clickstream-events"
CACHE_TTL = 5.0  # secondes : le stock affiché reste frais après un achat
CHECKOUTS = Counter("shop_checkouts_total", "Paiements tentés depuis la boutique", ["outcome"])
SHOP_EVENTS = Counter("shop_events_total", "Événements de navigation reçus de la boutique", ["type"])

events = EventPublisher()
clients: dict[str, ResilientClient] = {}
cache: dict[tuple, tuple[float, list]] = {}


@asynccontextmanager
async def lifespan(_: FastAPI):
    headers = {"X-API-Key": env("SHOP_API_KEY")}  # compte technique shop-svc
    clients["catalog"] = ResilientClient("catalog", env("CATALOG_URL"), headers=headers)
    # la saga (stock + paiement) peut prendre quelques secondes ; le retry est sûr grâce à l'Idempotency-Key
    clients["orders"] = ResilientClient("orders", env("ORDERS_URL"), headers=headers, timeout=10.0, attempts=2)
    await events.start()
    yield
    await events.stop()
    for c in clients.values():
        await c.aclose()


app = FastAPI(title="Market Shop API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "shop-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))

SESSION = r"^[A-Za-z0-9-]{8,64}$"


class CustomerIn(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(min_length=3, max_length=200, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class CartItem(BaseModel):
    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0, le=10)


class Checkout(BaseModel):
    customer: CustomerIn
    items: list[CartItem] = Field(min_length=1, max_length=20)
    session_id: str | None = Field(default=None, pattern=SESSION)


class ShopEvent(BaseModel):
    session_id: str = Field(pattern=SESSION)
    type: Literal["page_view", "product_view", "add_to_cart"]
    product_id: int | None = Field(default=None, gt=0)


# --------------------------------------------------------------------------
#  Catalogue (lecture via GraphQL, avec un petit cache)
# --------------------------------------------------------------------------
PRODUCTS_QUERY = """query($category: String, $search: String) {
  products(status: active, category: $category, search: $search, limit: 100) {
    productId name category priceCents description tags attributes
    stock { quantity lowStock }
  }
}"""


async def graphql(query: str, variables: dict | None = None) -> dict:
    r = await clients["catalog"].request("POST", "/v1/graphql", json={"query": query, "variables": variables or {}})
    payload = r.json()
    if payload.get("errors"):
        raise UpstreamError(f"catalog: {payload['errors'][0].get('message')}")
    return payload["data"]


def to_shop_product(p: dict) -> dict:
    stock = p.get("stock") or {}
    qty = stock.get("quantity", 0)
    return {"product_id": p["productId"], "name": p["name"], "category": p["category"],
            "price_cents": p["priceCents"], "description": p.get("description"), "tags": p.get("tags") or [],
            "attributes": p.get("attributes") or {}, "available": qty,
            "availability": "rupture" if qty <= 0 else ("bientot_epuise" if stock.get("lowStock") else "en_stock")}


@app.get("/v1/shop/products")
async def products(category: str | None = None, search: str | None = None) -> list[dict]:
    key = (category or None, (search or "").strip()[:50] or None)
    hit = cache.get(key)
    if hit and time.monotonic() - hit[0] < CACHE_TTL:
        return hit[1]
    try:
        data = await graphql(PRODUCTS_QUERY, {"category": key[0], "search": key[1]})
    except DOWN as exc:
        if hit:  # mode dégradé : dernière liste connue
            return hit[1]
        raise HTTPException(503, "Catalogue momentanément indisponible") from exc
    items = [to_shop_product(p) for p in data["products"]]
    cache[key] = (time.monotonic(), items)
    return items


@app.get("/v1/shop/categories")
async def categories() -> list[str]:
    try:
        return (await graphql("{ categories }"))["categories"]
    except DOWN as exc:
        raise HTTPException(503, "Catalogue momentanément indisponible") from exc


# --------------------------------------------------------------------------
#  Navigation -> Kafka (même topic que le site simulé : paniers abandonnés, data lake)
# --------------------------------------------------------------------------
async def click(session_id: str, etype: str, product_id: int | None, customer_id: int | None = None,
                event_id: str | None = None) -> None:
    await events.publish(CLICK_TOPIC, session_id, {
        "event_id": event_id or str(uuid.uuid4()), "session_id": session_id, "customer_id": customer_id,
        "type": etype, "product_id": product_id, "source": "website", "channel": "boutique"})


@app.post("/v1/shop/events", status_code=202)
async def shop_event(body: ShopEvent) -> dict:
    SHOP_EVENTS.labels(body.type).inc()
    await click(body.session_id, body.type, body.product_id)
    return {"accepted": True}


# --------------------------------------------------------------------------
#  Paiement du panier
# --------------------------------------------------------------------------
MESSAGES = {
    "PAID": "Commande confirmée, merci pour votre achat !",
    "PAYMENT_FAILED": "Paiement refusé",
    "CANCELLED": "Commande annulée",
}


# codes techniques de la saga -> messages lisibles par un client
REASONS = {
    "AMOUNT_LIMIT_EXCEEDED": "le montant dépasse le plafond de paiement de 200 €",
    "PAYMENT_REFUSED": "votre banque a refusé le paiement",
    "PAYMENT_SERVICE_UNAVAILABLE": "le service de paiement est momentanément indisponible",
    "OUT_OF_STOCK": "un produit n'est plus disponible en quantité suffisante",
    "PRODUCT_NOT_IN_STOCK": "un produit n'est plus disponible",
    "INVENTORY_UNAVAILABLE": "le stock ne peut pas être vérifié pour le moment",
}


def outcome(order: dict) -> dict:
    status = order["status"]
    message = MESSAGES.get(status, "Commande enregistrée")
    reason = order.get("failure_reason")
    if reason and status != "PAID":
        message = f"{message} : {REASONS.get(reason, 'réessayez plus tard')}"
    return {"reference": order["reference"], "status": status, "ok": status == "PAID", "message": message,
            "total_cents": order["total_cents"], "created_at": order["created_at"],
            "items": [{"product_id": i["product_id"], "quantity": i["quantity"],
                       "unit_price_cents": i["unit_price_cents"]} for i in order.get("items", [])]}


@app.post("/v1/shop/checkout", status_code=201)
async def checkout(body: Checkout, response: Response,
                   idempotency_key: str = Header(alias="Idempotency-Key", pattern=SESSION)) -> dict:
    session_id = body.session_id or idempotency_key
    try:
        r = await clients["orders"].request("POST", "/v1/customers", json=body.customer.model_dump())
        if r.status_code not in (200, 201):
            raise HTTPException(422, "Nom ou email invalide")
        customer_id = r.json()["id"]
        # le checkout est publié avant la commande : la session n'est plus un « panier abandonné »
        await click(session_id, "checkout", None, customer_id, event_id=f"checkout-{idempotency_key}")
        r = await clients["orders"].request(
            "POST", "/v1/orders", headers={"Idempotency-Key": f"shop-{idempotency_key}"},
            json={"customer_id": customer_id, "items": [i.model_dump() for i in body.items]})
    except DOWN as exc:
        CHECKOUTS.labels("unavailable").inc()
        raise HTTPException(503, "Boutique momentanément indisponible, votre carte n'a pas été débitée") from exc
    if r.status_code == 422:
        CHECKOUTS.labels("rejected").inc()
        raise HTTPException(422, "Un produit du panier n'est plus disponible")
    if r.status_code not in (200, 201):
        CHECKOUTS.labels("error").inc()
        raise HTTPException(502, "Commande impossible pour le moment")
    result = outcome(r.json())
    if r.status_code == 200:
        response.status_code = 200  # rejeu : même commande renvoyée, aucun double paiement
    else:
        CHECKOUTS.labels(result["status"].lower()).inc()
    log.info("shop_checkout", extra={"event": "checkout", "reference": result["reference"], "status": result["status"]})
    cache.clear()  # le stock a changé
    return result
