"""Écritures idempotentes vers PostgreSQL (schéma analytics) et vers Kafka.

Exactly-once de bout en bout = offsets Kafka dans le checkpoint Spark
                              + puits idempotents (clé primaire déterministe, UPSERT).
Si un micro-batch est rejoué après une panne, il réécrit exactement les mêmes lignes.
"""
from __future__ import annotations

import json
import os
from typing import Iterable

import psycopg
from prometheus_client import Counter

from jobs.common import analytics_dsn

ALERTS_EMITTED = Counter("spark_streaming_alerts_emitted_total", "Alertes nouvelles émises", ["type"])


def insert_alerts(spark, alerts: Iterable[dict]) -> int:
    """Insère les alertes (ON CONFLICT DO NOTHING) puis publie seulement les NOUVELLES dans Kafka."""
    alerts = list(alerts)
    if not alerts:
        return 0
    fresh = []
    with psycopg.connect(analytics_dsn()) as conn:
        for a in alerts:
            row = conn.execute(
                """INSERT INTO alerts (alert_id, type, severity, entity, message, value, event_time)
                   VALUES (%(alert_id)s, %(type)s, %(severity)s, %(entity)s, %(message)s, %(value)s, %(event_time)s)
                   ON CONFLICT (alert_id) DO NOTHING RETURNING created_at""", a).fetchone()
            if row:
                fresh.append({**a, "created_at": row[0]})
    for a in fresh:
        ALERTS_EMITTED.labels(a["type"]).inc()
    if fresh:
        rows = [(a["alert_id"], json.dumps(a, default=str)) for a in fresh]
        (spark.createDataFrame(rows, "key string, value string")
         .write.format("kafka")
         .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
         .option("topic", "alerts").save())
    return len(fresh)


def upsert_orders_window(rows: list) -> None:
    if not rows:
        return
    with psycopg.connect(analytics_dsn()) as conn:
        for r in rows:
            conn.execute(
                """INSERT INTO orders_window (window_start, window_end, orders_count, paid_count, revenue_cents,
                                              failed_payments, updated_at)
                   VALUES (%s, %s, %s, %s, %s, %s, now())
                   ON CONFLICT (window_start) DO UPDATE SET
                     orders_count = EXCLUDED.orders_count, paid_count = EXCLUDED.paid_count,
                     revenue_cents = EXCLUDED.revenue_cents, failed_payments = EXCLUDED.failed_payments,
                     updated_at = now()""",
                (r["window_start"], r["window_end"], r["orders_count"], r["paid_count"], r["revenue_cents"],
                 r["failed_payments"]))


def upsert_warehouse_fill(rows: list) -> None:
    if not rows:
        return
    with psycopg.connect(analytics_dsn()) as conn:
        for r in rows:
            conn.execute(
                """INSERT INTO warehouse_fill (warehouse_id, window_start, window_end, units, capacity_units, fill_rate, updated_at)
                   VALUES (%s, %s, %s, %s, %s, %s, now())
                   ON CONFLICT (warehouse_id, window_start) DO UPDATE SET
                     units = EXCLUDED.units, capacity_units = EXCLUDED.capacity_units,
                     fill_rate = EXCLUDED.fill_rate, window_end = EXCLUDED.window_end, updated_at = now()""",
                (r["warehouse_id"], r["window_start"], r["window_end"], r["units"], r["capacity_units"], r["fill_rate"]))
