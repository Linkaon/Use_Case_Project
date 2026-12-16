"""catalog-api (:8004) — catalogue produits. MongoDB (collection `catalog`) + API GraphQL contract-first."""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from ariadne import (
    MutationType,
    ObjectType,
    QueryType,
    ScalarType,
    SchemaDirectiveVisitor,
    load_schema_from_path,
    make_executable_schema,
)
from ariadne.asgi import GraphQL
from fastapi import FastAPI, Request, Response
from graphql import GraphQLError, default_field_resolver
from market_common.auth import AuthError, authenticate
from market_common.config import env
from market_common.kafka import EventPublisher
from market_common.observability import setup_observability
from market_common.resilience import BulkheadFullError, CircuitOpenError, ResilientClient, UpstreamError
from pymongo import AsyncMongoClient, ReturnDocument

from catalog_svc import gold

log = logging.getLogger("catalog")
SCHEMA_PATH = Path(__file__).with_name("schema.graphql")
state: dict = {}
events = EventPublisher()


def collection():
    return state["db"]["catalog"]


def gql_error(message: str, code: str) -> GraphQLError:
    return GraphQLError(message, extensions={"code": code})


# --------------------------------------------------------------------------
#  Sécurité : directive @auth déclarée dans le contrat, appliquée à chaque champ
# --------------------------------------------------------------------------
class AuthDirective(SchemaDirectiveVisitor):
    def visit_field_definition(self, field, object_type):
        required = set(self.args.get("requires") or [])
        original = field.resolve or default_field_resolver
        field_name = field.ast_node.name.value if field.ast_node else "?"

        def resolve(obj, info, **kwargs):
            ctx = info.context
            principal = ctx.get("principal")
            if principal is None:
                log.warning("access_denied", extra={"event": "access_denied", "status": 401, "user": "anonymous",
                                                     "action": f"graphql:{field_name}", "reason": ctx.get("auth_error")})
                raise gql_error(ctx.get("auth_error") or "Authentification requise", "UNAUTHENTICATED")
            if not required.intersection(principal.roles):
                log.warning("access_denied", extra={"event": "access_denied", "status": 403, "user": principal.sub,
                                                     "action": f"graphql:{field_name}"})
                raise gql_error(f"Rôle insuffisant pour {field_name} (requis : {', '.join(sorted(required))})",
                                "FORBIDDEN")
            return original(obj, info, **kwargs)

        field.resolve = resolve
        return field


def get_context(request: Request, _data=None) -> dict:
    ctx: dict = {"request": request, "principal": None, "auth_error": None, "stock_cache": None}
    try:
        ctx["principal"] = authenticate(request.headers.get("authorization"), request.headers.get("x-api-key"))
    except AuthError as err:
        ctx["auth_error"] = err.detail
    return ctx


# --------------------------------------------------------------------------
#  Résolveurs
# --------------------------------------------------------------------------
query = QueryType()
mutation = MutationType()
product = ObjectType("Product")
json_scalar = ScalarType("JSON", serializer=lambda v: v, value_parser=lambda v: v)
product.set_alias("productId", "product_id")  # champ GraphQL camelCase <- champ MongoDB snake_case
product.set_alias("priceCents", "price_cents")


@product.field("id")
def resolve_id(doc, _info):
    return str(doc["_id"])


@product.field("indexedAt")
def resolve_indexed_at(doc, _info):
    value = doc.get("indexed_at")
    return value.isoformat() if isinstance(value, datetime) else value


@product.field("tags")
def resolve_tags(doc, _info):
    return doc.get("tags") or []


@product.field("stock")
async def resolve_stock(doc, info):
    """Appel à l'API Stock (un seul appel par requête GraphQL, mis en cache dans le contexte)."""
    ctx = info.context
    if ctx["stock_cache"] is None:
        principal = ctx["principal"]
        headers = ({"Authorization": f"Bearer {principal.token}"} if principal.kind == "user"
                   else {"X-API-Key": env("CATALOG_API_KEY")})
        try:
            r = await state["inventory"].request("GET", "/v1/stock", headers=headers)
            ctx["stock_cache"] = {s["product_id"]: s for s in r.json()} if r.status_code == 200 else {}
        except (CircuitOpenError, BulkheadFullError, UpstreamError):
            ctx["stock_cache"] = {}
    s = ctx["stock_cache"].get(doc["product_id"])
    if not s:
        return None
    return {"quantity": s["quantity"], "warehouseId": s["warehouse_id"],
            "lowStock": s["quantity"] <= s["low_stock_threshold"]}


@product.field("salesStats")
async def resolve_sales(doc, _info):
    row = (await gold.product_sales()).get(doc["product_id"])
    if not row:
        return None
    return {"unitsSold7d": int(row["units_7d"]), "revenueCents7d": int(row["revenue_cents_7d"]),
            "rank": int(row["rank"]), "updatedAt": str(row.get("computed_at") or "")}


@query.field("products")
async def resolve_products(*_, category=None, status=None, search=None, limit=50, offset=0):
    flt: dict = {}
    if category:
        flt["category"] = category
    if status:
        flt["status"] = status
    if search:
        flt["$text"] = {"$search": search}
    cursor = collection().find(flt).sort("product_id", 1).skip(max(offset, 0)).limit(max(1, min(limit, 200)))
    return await cursor.to_list(length=None)


@query.field("product")
async def resolve_product(*_, productId):
    return await collection().find_one({"product_id": productId})


@query.field("productsByIds")
async def resolve_products_by_ids(*_, ids):
    return await collection().find({"product_id": {"$in": ids[:200]}}).to_list(length=None)


@query.field("categories")
async def resolve_categories(*_):
    return sorted(await collection().distinct("category"))


@query.field("topProducts")
async def resolve_top(*_, limit=5):
    rows = sorted((await gold.product_sales()).values(), key=lambda r: r["rank"])[: max(1, min(limit, 50))]
    names = {d["product_id"]: d async for d in collection().find(
        {"product_id": {"$in": [int(r["product_id"]) for r in rows]}}, {"product_id": 1, "name": 1, "category": 1})}
    return [{"productId": int(r["product_id"]), "name": names.get(int(r["product_id"]), {}).get("name"),
             "category": names.get(int(r["product_id"]), {}).get("category"),
             "unitsSold7d": int(r["units_7d"]), "revenueCents7d": int(r["revenue_cents_7d"]), "rank": int(r["rank"])}
            for r in rows]


def _validate(data: dict) -> None:
    if "priceCents" in data and (data["priceCents"] is None or data["priceCents"] < 0):
        raise gql_error("priceCents doit être un entier positif (centimes)", "BAD_USER_INPUT")
    for key in ("name", "category"):
        if key in data and (data[key] is None or not str(data[key]).strip()):
            raise gql_error(f"{key} ne peut pas être vide", "BAD_USER_INPUT")
    if "attributes" in data and data["attributes"] is not None and not isinstance(data["attributes"], dict):
        raise gql_error("attributes doit être un objet JSON", "BAD_USER_INPUT")


FIELD_MAP = {"name": "name", "category": "category", "priceCents": "price_cents", "tags": "tags",
             "description": "description", "attributes": "attributes", "status": "status"}


async def _publish(doc: dict, event_type: str, who: str) -> None:
    await events.publish("catalog-events", doc["product_id"], {
        "event_id": f"{event_type}-{doc['product_id']}-{int(datetime.now().timestamp() * 1000)}",
        "type": event_type, "product_id": doc["product_id"], "price_cents": doc["price_cents"],
        "status": doc["status"], "by": who})


@mutation.field("createProduct")
async def resolve_create(_, info, input):
    _validate(input)
    counter = await state["db"]["counters"].find_one_and_update(
        {"_id": "product_id"}, {"$inc": {"seq": 1}}, upsert=True, return_document=ReturnDocument.AFTER)
    doc = {
        "product_id": int(counter["seq"]), "name": input["name"].strip(), "category": input["category"].strip(),
        "price_cents": int(input["priceCents"]), "status": "active", "tags": input.get("tags") or [],
        "description": input.get("description") or "", "attributes": input.get("attributes") or {},
        "indexed_at": datetime.now(timezone.utc),
    }
    result = await collection().insert_one(doc)
    doc["_id"] = result.inserted_id
    # Lien catalogue -> stock : le service Stock crée la ligne (quantité 0). Mini-saga : si ça échoue, on annule.
    try:
        r = await state["inventory"].request("POST", "/v1/stock", json={
            "product_id": doc["product_id"], "warehouse_id": input.get("warehouseId") or 1, "quantity": 0})
        if r.status_code not in (200, 201):
            raise UpstreamError(f"inventory HTTP {r.status_code}: {r.text[:200]}")
    except (CircuitOpenError, BulkheadFullError, UpstreamError) as exc:
        await collection().delete_one({"_id": doc["_id"]})
        raise gql_error(f"Création annulée : stock indisponible ({exc})", "SERVICE_UNAVAILABLE") from exc
    await _publish(doc, "product_created", info.context["principal"].sub)
    return doc


async def _update(product_id: int, changes: dict, who: str, event_type: str) -> dict:
    doc = await collection().find_one_and_update(
        {"product_id": product_id}, {"$set": {**changes, "indexed_at": datetime.now(timezone.utc)}},
        return_document=ReturnDocument.AFTER)
    if not doc:
        raise gql_error(f"Produit {product_id} inconnu", "NOT_FOUND")
    await _publish(doc, event_type, who)
    return doc


@mutation.field("updateProduct")
async def resolve_update(_, info, productId, input):
    _validate(input)
    changes = {FIELD_MAP[k]: v for k, v in input.items() if k in FIELD_MAP and v is not None}
    if "price_cents" in changes:
        changes["price_cents"] = int(changes["price_cents"])
    if not changes:
        raise gql_error("Aucun champ à modifier", "BAD_USER_INPUT")
    return await _update(productId, changes, info.context["principal"].sub, "product_updated")


@mutation.field("archiveProduct")
async def resolve_archive(_, info, productId):
    return await _update(productId, {"status": "inactive"}, info.context["principal"].sub, "product_archived")


schema = make_executable_schema(
    load_schema_from_path(str(SCHEMA_PATH)), query, mutation, product, json_scalar, directives={"auth": AuthDirective},
)


# --------------------------------------------------------------------------
#  Application
# --------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_: FastAPI):
    client = AsyncMongoClient(env("MONGO_URL"), serverSelectionTimeoutMS=5000)
    state["mongo"] = client
    state["db"] = client[env("MONGO_DB", "market")]
    state["inventory"] = ResilientClient("inventory", env("INVENTORY_URL"),
                                         headers={"X-API-Key": env("CATALOG_API_KEY")})
    await events.start()
    yield
    await events.stop()
    await state["inventory"].aclose()
    await client.close()


app = FastAPI(title="Market Catalog API (GraphQL)", version="1.0.0", lifespan=lifespan)
setup_observability(app, "catalog-api")
graphql_app = GraphQL(schema, context_value=get_context, debug=False)


@app.get("/v1/graphql")
async def graphql_explorer(request: Request):
    return await graphql_app.handle_request(request)


@app.post("/v1/graphql")
async def graphql_endpoint(request: Request):
    return await graphql_app.handle_request(request)


@app.get("/v1/graphql/schema.graphql")
def graphql_contract() -> Response:
    return Response(SCHEMA_PATH.read_text(encoding="utf-8"), media_type="text/plain; charset=utf-8")


@app.get("/health/deep", include_in_schema=False)
async def deep_health() -> dict:
    try:
        await state["mongo"].admin.command("ping")
        return {"mongo": "ok"}
    except Exception as exc:  # pragma: no cover
        return {"mongo": f"ko: {exc}"}
