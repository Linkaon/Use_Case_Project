"""Simulateur d'activité du site Market.

- publie les clics des visiteurs dans Kafka (topic clickstream-events) ;
- passe de vraies commandes via l'API gateway (compte technique, clé d'API) ;
- simule la logistique : réassorts (PUT /v1/inventory) et avancement des commandes.

Options :  --rate 1 (commandes/s)   --spike 60 (pic x20 pendant 60 s)   --duration 0 (infini)
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import httpx
from aiokafka import AIOKafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s simulator %(levelname)s %(message)s")
log = logging.getLogger("simulator")

GATEWAY = os.getenv("GATEWAY_URL", "http://gateway:8080")
API_KEY = os.getenv("SIMULATOR_API_KEY", "")
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CHEAP = [1, 2, 3, 5, 7, 9, 10, 11, 12, 14, 16, 18, 19]
EXPENSIVE = [4, 13, 17]  # au-dessus de 200 € : le paiement sera refusé


def iso(dt: datetime | None = None) -> str:
    return (dt or datetime.now(timezone.utc)).isoformat()


class Simulator:
    def __init__(self, rate: float):
        self.rate = rate
        self.multiplier = 1.0
        self.http = httpx.AsyncClient(base_url=GATEWAY, headers={"X-API-Key": API_KEY}, timeout=10)
        self.kafka: AIOKafkaProducer | None = None
        self.customers: list[int] = list(range(1, 31))
        self.stats = {"sessions": 0, "orders": 0, "abandoned": 0, "errors": 0}

    async def start(self) -> None:
        self.kafka = AIOKafkaProducer(bootstrap_servers=KAFKA, enable_idempotence=True, acks="all",
                                      value_serializer=lambda v: json.dumps(v).encode(),
                                      key_serializer=lambda k: k.encode())
        for _ in range(30):
            try:
                await self.kafka.start()
                break
            except Exception:
                log.info("Kafka pas prêt, nouvel essai...")
                await asyncio.sleep(3)
        for _ in range(60):
            try:
                r = await self.http.get("/v1/customers")
                if r.status_code == 200:
                    self.customers = [c["id"] for c in r.json()]
                    break
            except httpx.HTTPError:
                pass
            log.info("Gateway pas prête, nouvel essai...")
            await asyncio.sleep(3)

    async def click(self, session_id: str, customer_id: int, etype: str, product_id: int | None) -> None:
        event = {"event_id": str(uuid.uuid4()), "session_id": session_id, "customer_id": customer_id,
                 "type": etype, "product_id": product_id, "source": "website", "ts": iso()}
        await self.kafka.send_and_wait("clickstream-events", event, key=session_id)
        if random.random() < 0.02:  # doublon volontaire : Spark doit le compter une seule fois
            await self.kafka.send_and_wait("clickstream-events", event, key=session_id)
        if random.random() < 0.01:  # événement corrompu : mis en quarantaine par le contrôle qualité (silver)
            bad = {**event, "event_id": str(uuid.uuid4()), "session_id": None, "product_id": -1}
            await self.kafka.send_and_wait("clickstream-events", bad, key="corrupted")
        if random.random() < 0.02:  # événement très en retard : écarté par le watermark
            late = {**event, "event_id": str(uuid.uuid4()), "ts": iso(datetime.now(timezone.utc) - timedelta(minutes=15))}
            await self.kafka.send_and_wait("clickstream-events", late, key=session_id)

    async def session(self) -> None:
        self.stats["sessions"] += 1
        session_id = f"s-{uuid.uuid4().hex[:12]}"
        customer = random.choice(self.customers)
        expensive = random.random() < 0.08
        products = random.sample(CHEAP, k=random.randint(1, 2))
        if expensive:
            products = [random.choice(EXPENSIVE)]
        for _ in range(random.randint(1, 3)):
            await self.click(session_id, customer, "page_view", random.choice(CHEAP))
        for p in products:
            await self.click(session_id, customer, "add_to_cart", p)
        if random.random() < 0.15:  # panier abandonné : pas de checkout
            self.stats["abandoned"] += 1
            return
        await self.click(session_id, customer, "checkout", None)
        body = {"customer_id": customer,
                "items": [{"product_id": p, "quantity": 1} for p in products]}
        try:
            r = await self.http.post("/v1/orders", json=body, headers={"Idempotency-Key": session_id})
            if r.status_code in (200, 201):
                self.stats["orders"] += 1
            else:
                self.stats["errors"] += 1
                log.warning("Commande refusée : %s %s", r.status_code, r.text[:200])
        except httpx.HTTPError as exc:
            self.stats["errors"] += 1
            log.warning("Gateway injoignable : %s", exc)

    async def traffic(self, duration: float) -> None:
        end = time.monotonic() + duration if duration else float("inf")
        while time.monotonic() < end:
            asyncio.create_task(self.session())
            await asyncio.sleep(1 / max(self.rate * self.multiplier, 0.01))

    async def logistics(self) -> None:
        """Réassort des produits sous leur seuil + avancement des commandes payées."""
        while True:
            await asyncio.sleep(5)
            try:
                # Réassort d'urgence : un seul produit, seulement en rupture (les ruptures proches restent visibles)
                r = await self.http.get("/v1/stock", params={"below_threshold": "true"})
                urgent = [s for s in (r.json() if r.status_code == 200 else [])
                          if s["quantity"] == 0]
                if urgent and random.random() < 0.3:
                    s = urgent[0]
                    await self.http.put(f"/v1/inventory/{s['product_id']}", json={"quantity": s["low_stock_threshold"] * 6})
                for current, nxt in (("PREPARING", "DELIVERED"), ("PAID", "PREPARING")):
                    r = await self.http.get("/v1/orders", params={"status": current, "limit": 3})
                    for o in (r.json().get("items", []) if r.status_code == 200 else []):
                        await self.http.patch(f"/v1/orders/{o['id']}/status", json={"status": nxt})
            except httpx.HTTPError as exc:
                log.warning("Logistique : %s", exc)
            log.info("stats %s", self.stats)

    async def spike(self, seconds: int) -> None:
        log.info("PIC DE COMMANDES pendant %ss (x20)", seconds)
        self.multiplier = 20
        await asyncio.sleep(seconds)
        self.multiplier = 1
        log.info("Fin du pic")


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=float(os.getenv("SIMULATOR_ORDERS_PER_SECOND", "1")))
    parser.add_argument("--spike", type=int, default=0, help="durée d'un pic x20 (secondes)")
    parser.add_argument("--duration", type=float, default=0, help="0 = infini")
    parser.add_argument("--no-logistics", action="store_true")
    args = parser.parse_args()

    sim = Simulator(args.rate)
    await sim.start()
    tasks = [asyncio.create_task(sim.traffic(args.duration or args.spike))]
    if args.spike:
        tasks.append(asyncio.create_task(sim.spike(args.spike)))
    elif not args.no_logistics:
        asyncio.create_task(sim.logistics())
    await asyncio.gather(*tasks)
    await asyncio.sleep(3)
    log.info("Terminé : %s", sim.stats)
    await sim.kafka.stop()


if __name__ == "__main__":
    asyncio.run(main())
