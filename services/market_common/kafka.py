"""Publication d'événements métier dans Kafka (producteur idempotent, acks=all)."""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from prometheus_client import Counter

log = logging.getLogger("market.kafka")
PUBLISHED = Counter("kafka_events_published_total", "Événements publiés", ["topic", "result"])


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class EventPublisher:
    def __init__(self) -> None:
        self.bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        if not self.bootstrap:
            log.warning("KAFKA_BOOTSTRAP_SERVERS absent : publication désactivée")
            return
        try:
            self._producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap,
                enable_idempotence=True,  # pas de doublon côté producteur en cas de retry réseau
                acks="all",
                value_serializer=lambda v: json.dumps(v, default=str).encode(),
                key_serializer=lambda k: str(k).encode() if k is not None else None,
                request_timeout_ms=5000,
            )
            await self._producer.start()
        except Exception:  # Kafka indisponible : le service démarre quand même (dégradé)
            log.exception("Connexion Kafka impossible, publication désactivée")
            self._producer = None

    async def stop(self) -> None:
        if self._producer:
            await self._producer.stop()

    async def publish(self, topic: str, key, event: dict) -> None:
        event.setdefault("ts", now_iso())
        if not self._producer:
            PUBLISHED.labels(topic, "skipped").inc()
            return
        try:
            await self._producer.send_and_wait(topic, event, key=key)
            PUBLISHED.labels(topic, "ok").inc()
        except Exception:
            PUBLISHED.labels(topic, "error").inc()
            log.exception("Échec de publication Kafka", extra={"topic": topic})
