"""dashboard-api (:8006) — alimente l'écran : streaming (analytics), Stock, Catalogue, Prometheus, alertes SSE."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from aiokafka import AIOKafkaConsumer
from fastapi import Depends, FastAPI, Request
from fastapi.responses import StreamingResponse
from market_common.auth import Principal, require_role
from market_common.config import env
from market_common.db import make_pool
from market_common.kafka import EventPublisher
from market_common.observability import load_contract, setup_observability
from market_common.resilience import BulkheadFullError, CircuitOpenError, ResilientClient, UpstreamError
from pydantic import BaseModel, Field

log = logging.getLogger("dashboard")
DOWN = (CircuitOpenError, BulkheadFullError, UpstreamError)
SCREEN_ROLES = ("admin", "catalog_manager", "analyst", "logistics")
SATURATION = 0.90

pool = make_pool()
events = EventPublisher()
clients: dict[str, ResilientClient] = {}
subscribers: set[asyncio.Queue] = set()
seen_alerts: OrderedDict[str, None] = OrderedDict()


async def consume_alerts() -> None:
    """Lit le topic Kafka `alerts` et pousse chaque alerte (dédoublonnée) aux écrans connectés."""
    while True:
        consumer = AIOKafkaConsumer(
            "alerts", bootstrap_servers=env("KAFKA_BOOTSTRAP_SERVERS"),
            group_id=f"dashboard-{os.getenv('HOSTNAME', 'local')}", auto_offset_reset="latest",
            value_deserializer=lambda b: json.loads(b.decode()))
        try:
            await consumer.start()
            async for msg in consumer:
                alert = msg.value
                if alert.get("alert_id") in seen_alerts:
                    continue
                seen_alerts[alert.get("alert_id")] = None
                while len(seen_alerts) > 5000:
                    seen_alerts.popitem(last=False)
                for q in list(subscribers):
                    if not q.full():
                        q.put_nowait(alert)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Consommateur d'alertes en erreur, nouvel essai dans 5 s")
            await asyncio.sleep(5)
        finally:
            await consumer.stop()


@asynccontextmanager
async def lifespan(_: FastAPI):
    clients["inventory"] = ResilientClient("inventory", env("INVENTORY_URL"))
    clients["catalog"] = ResilientClient("catalog", env("CATALOG_URL"))
    clients["prometheus"] = ResilientClient("prometheus", env("PROMETHEUS_URL"), attempts=1)
    await pool.open(wait=True, timeout=60)
    await events.start()
    task = asyncio.create_task(consume_alerts())
    yield
    task.cancel()
    await events.stop()
    for c in clients.values():
        await c.aclose()
    await pool.close()


app = FastAPI(title="Market Dashboard API", version="1.0.0", lifespan=lifespan)
setup_observability(app, "dashboard-api")
load_contract(app, str(Path(__file__).with_name("openapi.yaml")))


def user_headers(principal: Principal) -> dict:
    """Propagation du jeton : les autres services appliquent les droits de l'utilisateur lui-même."""
    return {"Authorization": f"Bearer {principal.token}"}


async def recent_alerts(limit: int = 20) -> list[dict]:
    async with pool.connection() as conn:
        return await (await conn.execute(
            "SELECT * FROM alerts ORDER BY created_at DESC LIMIT %s", (max(1, min(limit, 200)),))).fetchall()


@app.get("/v1/dashboard/summary")
async def summary(principal: Principal = Depends(require_role(*SCREEN_ROLES))) -> dict:
    async with pool.connection() as conn:
        today = await (await conn.execute(
            """SELECT COALESCE(sum(orders_count),0)::int AS orders, COALESCE(sum(paid_count),0)::int AS paid,
                      COALESCE(sum(revenue_cents),0)::bigint AS revenue, COALESCE(sum(failed_payments),0)::int AS failed,
                      extract(epoch FROM now() - max(updated_at)) AS freshness
                 FROM orders_window WHERE window_start >= date_trunc('day', now())""")).fetchone()
        hourly = await (await conn.execute(
            """SELECT to_char(date_trunc('hour', window_start), 'HH24:00') AS hour,
                      sum(orders_count)::int AS orders, sum(revenue_cents)::bigint AS revenue_cents
                 FROM orders_window WHERE window_start >= date_trunc('day', now())
                GROUP BY date_trunc('hour', window_start) ORDER BY date_trunc('hour', window_start)""")).fetchall()

    stock_summary, low_stock = {}, []
    try:
        r = await clients["inventory"].request("GET", "/v1/stock/summary", headers=user_headers(principal))
        stock_summary = r.json() if r.status_code == 200 else {}
        r = await clients["inventory"].request("GET", "/v1/stock", params={"below_threshold": "true"},
                                               headers=user_headers(principal))
        low_stock = r.json()[:15] if r.status_code == 200 else []
    except DOWN:
        log.warning("inventory indisponible pour le résumé")
    if low_stock:  # noms des produits : API catalogue (pas de jointure entre services)
        try:
            r = await clients["catalog"].request("POST", "/v1/graphql", headers=user_headers(principal), json={
                "query": "query($ids:[Int!]!){ productsByIds(ids:$ids){ productId name category } }",
                "variables": {"ids": [s["product_id"] for s in low_stock]}})
            names = {p["productId"]: p for p in (r.json().get("data") or {}).get("productsByIds", [])}
        except DOWN:
            names = {}
        for s in low_stock:
            s["name"] = names.get(s["product_id"], {}).get("name")
            s["category"] = names.get(s["product_id"], {}).get("category")

    return {
        "kpis": {
            "orders_today": today["orders"],
            "revenue_today_cents": int(today["revenue"]),
            "average_basket_cents": int(today["revenue"] / today["paid"]) if today["paid"] else 0,
            "failed_payments_today": today["failed"],
            "stockout_rate": stock_summary.get("stockout_rate"),
            "low_stock_products": stock_summary.get("low_stock"),
            "freshness_seconds": round(float(today["freshness"]), 1) if today["freshness"] is not None else None,
        },
        "hourly": hourly,
        "low_stock": low_stock,
        "alerts": await recent_alerts(20),
    }


@app.get("/v1/dashboard/logistics")
async def logistics(principal: Principal = Depends(require_role("admin", "analyst", "logistics"))) -> dict:
    try:
        r = await clients["inventory"].request("GET", "/v1/warehouses", headers=user_headers(principal))
        warehouses = r.json() if r.status_code == 200 else []
    except DOWN:
        warehouses = []
    async with pool.connection() as conn:
        streamed = await (await conn.execute(
            """SELECT DISTINCT ON (warehouse_id) warehouse_id, window_start, window_end, units, capacity_units,
                      fill_rate::float AS fill_rate, updated_at
                 FROM warehouse_fill ORDER BY warehouse_id, window_start DESC""")).fetchall()
    by_id = {s["warehouse_id"]: s for s in streamed}
    for w in warehouses:
        s = by_id.get(w["id"])
        w["streaming_fill_rate"] = s["fill_rate"] if s else None
        w["streaming_window"] = s["window_start"] if s else None
        rate = w["streaming_fill_rate"] if w["streaming_fill_rate"] is not None else w["fill_rate"]
        w["status"] = "saturation_proche" if rate > SATURATION else "normal"
    return {"warehouses": warehouses, "threshold": SATURATION}


SERVICES = [
    ("gateway", "API gateway (NGINX)"), ("auth-api", "Authentification"), ("orders-api", "Commandes"),
    ("catalog-api", "Catalogue"), ("inventory-api", "Stock"), ("payments-api", "Paiement"),
    ("dashboard-api", "Dashboard"), ("shop-api", "Boutique en ligne"), ("kafka-pipeline", "Pipeline Kafka / Spark"),
]


async def prom(expr: str) -> list[dict]:
    try:
        r = await clients["prometheus"].request("GET", "/api/v1/query", params={"query": expr})
        return r.json().get("data", {}).get("result", [])
    except DOWN:
        return []


def scalar(result: list[dict]) -> float | None:
    if not result:
        return None
    value = float(result[0]["value"][1])
    return None if value != value else value  # NaN -> None


@app.get("/v1/dashboard/observability", dependencies=[Depends(require_role("admin"))])
async def observability() -> dict:
    async def http_service(name: str) -> dict:
        sel = f'service="{name}"'
        up, p95, err, rps = await asyncio.gather(
            prom(f'up{{job="{name}"}}'),
            prom(f"histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket{{{sel}}}[1m])))"),
            prom(f'sum(rate(http_requests_total{{{sel},status=~"5.."}}[1m])) / clamp_min(sum(rate(http_requests_total{{{sel}}}[1m])), 1e-9)'),
            prom(f"sum(rate(http_requests_total{{{sel}}}[1m]))"))
        return {"up": scalar(up), "p95_ms": None if scalar(p95) is None else round(scalar(p95) * 1000, 1),
                "error_rate": scalar(err) or 0.0, "throughput_rps": round(scalar(rps) or 0.0, 2)}

    async def gateway() -> dict:
        up, rps = await asyncio.gather(prom("nginx_up"), prom("sum(rate(nginx_http_requests_total[1m]))"))
        return {"up": scalar(up), "p95_ms": None, "error_rate": None, "throughput_rps": round(scalar(rps) or 0.0, 2)}

    async def pipeline() -> dict:
        up, lag, rate, kafka = await asyncio.gather(
            prom('up{job="spark-streaming"}'), prom("max(spark_streaming_offsets_behind_latest)"),
            prom("sum(spark_streaming_input_rows_per_second)"),
            prom("sum(rate(kafka_topic_partition_current_offset[1m]))"))
        return {"up": scalar(up), "lag_messages": scalar(lag), "input_rows_per_second": round(scalar(rate) or 0, 2),
                "kafka_messages_per_second": round(scalar(kafka) or 0, 2), "p95_ms": None, "error_rate": None,
                "throughput_rps": round(scalar(rate) or 0, 2)}

    results = await asyncio.gather(*[
        gateway() if key == "gateway" else pipeline() if key == "kafka-pipeline" else http_service(key)
        for key, _ in SERVICES])
    services = []
    for (key, label), m in zip(SERVICES, results):
        degraded = (m["up"] != 1.0 or (m.get("error_rate") or 0) > 0.05 or (m.get("p95_ms") or 0) > 1000
                    or (m.get("lag_messages") or 0) > 1000)
        services.append({"key": key, "label": label, **m, "status": "dégradé" if degraded else "OK"})

    firing = await prom('ALERTS{alertstate="firing"}')
    breakers = await prom("max by (name) (circuit_breaker_state)")
    return {
        "services": services,
        "firing_alerts": [r["metric"] for r in firing],
        "circuit_breakers": [{"name": b["metric"].get("name"),
                              "state": {0: "fermé", 1: "ouvert", 2: "semi-ouvert"}.get(int(float(b["value"][1])))}
                             for b in breakers],
    }


@app.get("/v1/alerts", dependencies=[Depends(require_role(*SCREEN_ROLES))])
async def alerts(limit: int = 50) -> list[dict]:
    return await recent_alerts(limit)


@app.get("/v1/alerts/stream", dependencies=[Depends(require_role(*SCREEN_ROLES))])
async def alerts_stream(request: Request) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    subscribers.add(queue)

    async def stream():
        try:
            yield "event: ready\ndata: {}\n\n"
            while not await request.is_disconnected():
                try:
                    alert = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"event: alert\ndata: {json.dumps(alert, default=str)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            subscribers.discard(queue)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


class ClickEvent(BaseModel):
    type: Literal["page_view", "click"]
    page: str = Field(default="", max_length=100)
    product_id: int | None = None


@app.post("/v1/events", status_code=202)
async def track(body: ClickEvent, principal: Principal = Depends(require_role(*SCREEN_ROLES))) -> dict:
    event = {"event_id": str(uuid.uuid4()), "session_id": f"backoffice-{principal.sub}", "customer_id": None,
             "type": body.type, "page": body.page, "product_id": body.product_id, "source": "backoffice"}
    await events.publish("clickstream-events", event["session_id"], event)
    return {"accepted": True, "event_id": event["event_id"]}
