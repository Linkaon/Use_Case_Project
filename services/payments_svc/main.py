"""payments-api (:8003) — encaissement idempotent. Schéma PostgreSQL `payments`."""
from __future__ import annotations

import asyncio
import logging
import random
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from market_common.auth import Principal, require_role
from market_common.db import make_pool
from market_common.observability import load_contract, setup_observability
from pydantic import BaseModel, Field

from payments_svc.rules import decide

log = logging.getLogger("payments")
pool = make_pool()
CHAOS = {"latency_ms": 0, "error_rate": 0.0}
COLS = "id, order_id, amount_cents, status, reason, created_at"


@asynccontextmanager
async def lifespan(_: FastAPI):
    await pool.open(wait=True, timeout=60)
    yield
    await pool.close()


app = FastAPI(title="Market Payments API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "payments-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))


class PaymentRequest(BaseModel):
    order_id: int = Field(gt=0)
    amount_cents: int = Field(gt=0)


class Chaos(BaseModel):
    latency_ms: int = Field(default=0, ge=0, le=30000)
    error_rate: float = Field(default=0.0, ge=0, le=1)


@app.post("/v1/payments", status_code=201)
async def pay(body: PaymentRequest, response: Response,
              idempotency_key: str = Header(alias="Idempotency-Key", max_length=100),
              who: Principal = Depends(require_role("admin", "service_account", services={"orders-svc"}))) -> dict:
    if CHAOS["latency_ms"]:
        await asyncio.sleep(CHAOS["latency_ms"] / 1000)
    if CHAOS["error_rate"] and random.random() < CHAOS["error_rate"]:
        raise HTTPException(503, "Panne simulée (chaos)")

    async with pool.connection() as conn:
        previous = await (await conn.execute(
            f"SELECT {COLS}, idempotency_key FROM payments WHERE idempotency_key=%s OR order_id=%s",
            (idempotency_key, body.order_id))).fetchone()
        if previous:
            if previous.pop("idempotency_key") != idempotency_key:
                raise HTTPException(409, "Cette commande a déjà un paiement avec une autre clé")
            response.status_code = 200  # rejeu : même résultat, aucun double encaissement
            return previous
        status, reason = decide(body.amount_cents)
        try:
            row = await (await conn.execute(
                f"""INSERT INTO payments (order_id, amount_cents, status, reason, idempotency_key)
                    VALUES (%s, %s, %s, %s, %s) RETURNING {COLS}""",
                (body.order_id, body.amount_cents, status, reason, idempotency_key))).fetchone()
            await conn.commit()
        except psycopg.errors.UniqueViolation:  # deux requêtes identiques en parallèle
            await conn.rollback()
            response.status_code = 200
            return await (await conn.execute(f"SELECT {COLS} FROM payments WHERE idempotency_key=%s",
                                             (idempotency_key,))).fetchone()
    log.info("payment", extra={"event": "payment", "order_id": body.order_id, "status": status,
                               "amount_cents": body.amount_cents, "user": who.sub})
    return row


@app.get("/v1/payments/chaos", dependencies=[Depends(require_role("admin"))])
def get_chaos() -> dict:
    return CHAOS


@app.put("/v1/payments/chaos")
def set_chaos(body: Chaos, who: Principal = Depends(require_role("admin"))) -> dict:
    CHAOS.update(body.model_dump())
    log.warning("chaos_mode", extra={"event": "admin_action", "user": who.sub, **CHAOS})
    return CHAOS


@app.get("/v1/payments/{order_id}", dependencies=[Depends(require_role("admin", "service_account"))])
async def get_payment(order_id: int) -> dict:
    async with pool.connection() as conn:
        row = await (await conn.execute(f"SELECT {COLS} FROM payments WHERE order_id=%s", (order_id,))).fetchone()
    if not row:
        raise HTTPException(404, "Aucun paiement pour cette commande")
    return row
