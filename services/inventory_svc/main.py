"""inventory-api (:8002) — stock, entrepôts et réservations. Schéma PostgreSQL `inventory`."""
from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from market_common.auth import Principal, require_role
from market_common.db import make_pool
from market_common.kafka import EventPublisher
from market_common.observability import load_contract, setup_observability
from pydantic import BaseModel, Field

TOPIC = "inventory-events"
SATURATION = 0.90
pool = make_pool()
events = EventPublisher()

READERS = ("admin", "catalog_manager", "analyst", "logistics", "service_account")


@asynccontextmanager
async def lifespan(_: FastAPI):
    await pool.open(wait=True, timeout=60)
    await events.start()
    yield
    await events.stop()
    await pool.close()


app = FastAPI(title="Market Inventory API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "inventory-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))


class StockCreate(BaseModel):
    product_id: int = Field(gt=0)
    warehouse_id: int = Field(gt=0)
    quantity: int = Field(default=0, ge=0)
    low_stock_threshold: int = Field(default=10, ge=0)


class StockUpdate(BaseModel):
    quantity: int = Field(ge=0)
    low_stock_threshold: int | None = Field(default=None, ge=0)


class Item(BaseModel):
    product_id: int = Field(gt=0)
    quantity: int = Field(gt=0, le=100)


class ReserveRequest(BaseModel):
    order_id: int = Field(gt=0)
    items: list[Item] = Field(min_length=1, max_length=50)


class ReleaseRequest(BaseModel):
    order_id: int = Field(gt=0)


STOCK_COLS = "product_id, warehouse_id, quantity, low_stock_threshold, updated_at"


async def _warehouse_units(conn, warehouse_id: int) -> tuple[int, int]:
    row = await (await conn.execute(
        """SELECT w.capacity_units, COALESCE(SUM(s.quantity), 0)::int AS units
             FROM warehouses w LEFT JOIN stock s ON s.warehouse_id = w.id
            WHERE w.id = %s GROUP BY w.id""", (warehouse_id,))).fetchone()
    return (row["units"], row["capacity_units"]) if row else (0, 0)


async def _publish_changes(changes: list[dict], reason: str) -> None:
    """Publie un événement par produit modifié (après COMMIT : on ne publie que du vrai)."""
    if not changes:
        return
    async with pool.connection() as conn:
        for c in changes:
            units, capacity = await _warehouse_units(conn, c["warehouse_id"])
            await events.publish(TOPIC, c["warehouse_id"], {
                "event_id": str(uuid.uuid4()),
                "type": "stock_changed",
                "reason": reason,
                "product_id": c["product_id"],
                "warehouse_id": c["warehouse_id"],
                "quantity": c["quantity"],
                "delta": c["delta"],
                "low_stock_threshold": c["low_stock_threshold"],
                "warehouse_units": units,
                "capacity_units": capacity,
            })


@app.get("/v1/stock", dependencies=[Depends(require_role(*READERS))])
async def list_stock(below_threshold: bool = False, warehouse_id: int | None = None,
                     ids: str | None = Query(default=None, max_length=2000)) -> list[dict]:
    sql = f"SELECT {STOCK_COLS} FROM stock WHERE true"
    params: list = []
    if below_threshold:
        sql += " AND quantity <= low_stock_threshold"
    if warehouse_id is not None:
        sql += " AND warehouse_id = %s"
        params.append(warehouse_id)
    if ids:
        try:
            params.append([int(x) for x in ids.split(",") if x.strip()])
        except ValueError as exc:
            raise HTTPException(422, "ids doit être une liste d'entiers") from exc
        sql += " AND product_id = ANY(%s)"
    sql += " ORDER BY quantity ASC, product_id"
    async with pool.connection() as conn:
        return await (await conn.execute(sql, params)).fetchall()


@app.get("/v1/stock/summary", dependencies=[Depends(require_role(*READERS))])
async def stock_summary() -> dict:
    async with pool.connection() as conn:
        row = await (await conn.execute(
            """SELECT count(*)::int AS products,
                      count(*) FILTER (WHERE quantity = 0)::int AS out_of_stock,
                      count(*) FILTER (WHERE quantity <= low_stock_threshold)::int AS low_stock
                 FROM stock""")).fetchone()
    row["stockout_rate"] = round(row["out_of_stock"] / row["products"], 4) if row["products"] else 0.0
    return row


@app.get("/v1/stock/{product_id}", dependencies=[Depends(require_role(*READERS))])
async def get_stock(product_id: int) -> dict:
    async with pool.connection() as conn:
        row = await (await conn.execute(f"SELECT {STOCK_COLS} FROM stock WHERE product_id=%s", (product_id,))).fetchone()
    if not row:
        raise HTTPException(404, "Produit inconnu du stock")
    return row


@app.post("/v1/stock", status_code=201,
          dependencies=[Depends(require_role("admin", "service_account", services={"catalog-svc"}))])
async def create_stock(body: StockCreate, response: Response) -> dict:
    async with pool.connection() as conn:
        if not await (await conn.execute("SELECT 1 FROM warehouses WHERE id=%s", (body.warehouse_id,))).fetchone():
            raise HTTPException(422, "Entrepôt inconnu")
        row = await (await conn.execute(
            f"""INSERT INTO stock (product_id, warehouse_id, quantity, low_stock_threshold)
                VALUES (%s, %s, %s, %s) ON CONFLICT (product_id) DO NOTHING RETURNING {STOCK_COLS}""",
            (body.product_id, body.warehouse_id, body.quantity, body.low_stock_threshold))).fetchone()
        if row is None:  # idempotent : la ligne existait déjà
            response.status_code = 200
            return await (await conn.execute(f"SELECT {STOCK_COLS} FROM stock WHERE product_id=%s",
                                             (body.product_id,))).fetchone()
    await _publish_changes([{**row, "delta": row["quantity"]}], "product_created")
    return row


@app.put("/v1/inventory/{product_id}")
async def update_stock(product_id: int, body: StockUpdate,
                       who: Principal = Depends(require_role("admin", "logistics", "service_account"))) -> dict:
    async with pool.connection() as conn:
        current = await (await conn.execute(
            f"SELECT {STOCK_COLS} FROM stock WHERE product_id=%s FOR UPDATE", (product_id,))).fetchone()
        if not current:
            raise HTTPException(404, "Produit inconnu du stock")
        delta = body.quantity - current["quantity"]
        if delta > 0:  # une livraison ne peut pas faire déborder l'entrepôt
            units, capacity = await _warehouse_units(conn, current["warehouse_id"])
            if units + delta > capacity:
                raise HTTPException(409, f"Capacité de l'entrepôt dépassée ({units + delta}/{capacity})")
        row = await (await conn.execute(
            f"""UPDATE stock SET quantity=%s, low_stock_threshold=COALESCE(%s, low_stock_threshold), updated_at=now()
                 WHERE product_id=%s RETURNING {STOCK_COLS}""",
            (body.quantity, body.low_stock_threshold, product_id))).fetchone()
        await conn.commit()
    await _publish_changes([{**row, "delta": delta}], f"manual_update:{who.sub}")
    return row


@app.post("/v1/stock/reserve",
          dependencies=[Depends(require_role("admin", "service_account", services={"orders-svc"}))])
async def reserve(body: ReserveRequest) -> dict:
    """Tout ou rien : si un seul produit manque, rien n'est réservé. Rejouer = aucun effet."""
    items = {}
    for it in body.items:  # fusionne les doublons de produit
        items[it.product_id] = items.get(it.product_id, 0) + it.quantity
    changes: list[dict] = []
    async with pool.connection() as conn:
        async with conn.transaction():
            existing = await (await conn.execute(
                "SELECT product_id, quantity, status FROM reservations WHERE order_id=%s", (body.order_id,))).fetchall()
            if existing:
                return {"order_id": body.order_id, "status": existing[0]["status"], "items": existing, "replayed": True}
            for product_id in sorted(items):  # ordre fixe : pas de deadlock entre deux commandes
                qty = items[product_id]
                row = await (await conn.execute(
                    f"SELECT {STOCK_COLS} FROM stock WHERE product_id=%s FOR UPDATE", (product_id,))).fetchone()
                if not row:
                    raise HTTPException(404, f"Produit {product_id} inconnu du stock")
                if row["quantity"] < qty:
                    raise HTTPException(409, f"Stock insuffisant pour le produit {product_id} "
                                             f"({row['quantity']} disponibles, {qty} demandés)")
                updated = await (await conn.execute(
                    f"UPDATE stock SET quantity = quantity - %s, updated_at = now() WHERE product_id=%s RETURNING {STOCK_COLS}",
                    (qty, product_id))).fetchone()
                await conn.execute(
                    "INSERT INTO reservations (order_id, product_id, quantity, status) VALUES (%s, %s, %s, 'RESERVED')",
                    (body.order_id, product_id, qty))
                changes.append({**updated, "delta": -qty})
    await _publish_changes(changes, f"reserve:order-{body.order_id}")
    return {"order_id": body.order_id, "status": "RESERVED",
            "items": [{"product_id": p, "quantity": q} for p, q in sorted(items.items())], "replayed": False}


@app.post("/v1/stock/release",
          dependencies=[Depends(require_role("admin", "service_account", services={"orders-svc"}))])
async def release(body: ReleaseRequest) -> dict:
    """Compensation de la saga : rend le stock. Idempotent (une réservation n'est rendue qu'une fois)."""
    changes: list[dict] = []
    async with pool.connection() as conn:
        async with conn.transaction():
            rows = await (await conn.execute(
                """UPDATE reservations SET status='RELEASED', updated_at=now()
                    WHERE order_id=%s AND status='RESERVED' RETURNING product_id, quantity""",
                (body.order_id,))).fetchall()
            for r in rows:
                updated = await (await conn.execute(
                    f"UPDATE stock SET quantity = quantity + %s, updated_at = now() WHERE product_id=%s RETURNING {STOCK_COLS}",
                    (r["quantity"], r["product_id"]))).fetchone()
                changes.append({**updated, "delta": r["quantity"]})
    await _publish_changes(changes, f"release:order-{body.order_id}")
    return {"order_id": body.order_id, "status": "RELEASED" if rows else "NOTHING_TO_RELEASE", "items": rows}


@app.get("/v1/warehouses", dependencies=[Depends(require_role("admin", "analyst", "logistics"))])
async def warehouses() -> list[dict]:
    async with pool.connection() as conn:
        rows = await (await conn.execute(
            """SELECT w.id, w.name, w.capacity_units, COALESCE(SUM(s.quantity), 0)::int AS units
                 FROM warehouses w LEFT JOIN stock s ON s.warehouse_id = w.id
                GROUP BY w.id ORDER BY w.id""")).fetchall()
    for r in rows:
        r["fill_rate"] = round(r["units"] / r["capacity_units"], 4)
        r["status"] = "saturation_proche" if r["fill_rate"] > SATURATION else "normal"
    return rows
