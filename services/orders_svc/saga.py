"""Saga de création de commande (orchestration).

    1. prix     : catalogue (fait avant, dans main.py)
    2. réserve  : stock          -> échec : commande CANCELLED
    3. paiement : paiement       -> échec : on REND le stock (compensation) puis PAYMENT_FAILED
    4. succès   : PAID

La logique est indépendante de HTTP et de la base : elle reçoit ses dépendances,
ce qui permet de la tester unitairement avec des faux services.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Awaitable, Callable, Protocol

from prometheus_client import Counter

log = logging.getLogger("orders.saga")
SAGA_OUTCOMES = Counter("saga_outcomes_total", "Issue des sagas de commande", ["outcome"])
COMPENSATIONS = Counter("saga_compensations_total", "Compensations (stock rendu)", ["result"])

# Résultats possibles des appels distants
OK, INSUFFICIENT, NOT_FOUND, UNAVAILABLE = "ok", "insufficient", "not_found", "unavailable"
SUCCEEDED, FAILED = "SUCCEEDED", "FAILED"


@dataclass
class OrderDraft:
    order_id: int
    total_cents: int
    items: list[dict]  # [{"product_id", "quantity", "unit_price_cents"}]
    idempotency_key: str


class SagaDeps(Protocol):
    async def reserve(self, order_id: int, items: list[dict]) -> str: ...
    async def release(self, order_id: int) -> bool: ...
    async def pay(self, order_id: int, amount_cents: int, key: str) -> tuple[str, str | None]: ...


async def run_saga(order: OrderDraft, deps: SagaDeps,
                   set_status: Callable[[str, str | None], Awaitable[None]],
                   publish: Callable[[str, dict], Awaitable[None]]) -> tuple[str, str | None]:
    base = {"order_id": order.order_id, "total_cents": order.total_cents}

    async def finish(status: str, reason: str | None, event: str) -> tuple[str, str | None]:
        await set_status(status, reason)
        await publish(event, {**base, "status": status, "reason": reason})
        SAGA_OUTCOMES.labels(status).inc()
        log.info("saga_done", extra={"event": "saga", "order_id": order.order_id, "status": status, "reason": reason})
        return status, reason

    async def compensate() -> None:
        released = await deps.release(order.order_id)
        COMPENSATIONS.labels("ok" if released else "failed").inc()
        if not released:  # à reprendre par un job de réconciliation
            log.error("compensation_failed", extra={"event": "saga", "order_id": order.order_id})

    # Étape 2 : réservation du stock
    reservation = await deps.reserve(order.order_id, order.items)
    if reservation == INSUFFICIENT:
        return await finish("CANCELLED", "OUT_OF_STOCK", "order_cancelled")
    if reservation == NOT_FOUND:
        return await finish("CANCELLED", "PRODUCT_NOT_IN_STOCK", "order_cancelled")
    if reservation == UNAVAILABLE:
        await compensate()  # on ne sait pas si la réservation a eu lieu : release est idempotent
        return await finish("CANCELLED", "INVENTORY_UNAVAILABLE", "order_cancelled")

    # Étape 3 : paiement (rejouable grâce à l'Idempotency-Key)
    status, reason = await deps.pay(order.order_id, order.total_cents, f"order-{order.order_id}")
    if status == SUCCEEDED:
        return await finish("PAID", None, "order_paid")
    await compensate()  # le paiement a échoué : on rend le stock réservé
    if status == UNAVAILABLE:
        reason = "PAYMENT_SERVICE_UNAVAILABLE"
    return await finish("PAYMENT_FAILED", reason or "PAYMENT_REFUSED", "payment_failed")
