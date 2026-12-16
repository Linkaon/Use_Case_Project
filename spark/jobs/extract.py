"""Ingestion batch vers la zone LANDING (raw) du lac, sur RustFS.

Sources : PostgreSQL (rôle lake_reader, lecture seule) et MongoDB (catalogue).
- tables de référence (clients, stock, entrepôts, produits) : extraction complète ;
- tables de faits (commandes, lignes, paiements) : extraction INCRÉMENTALE
  (seulement ce qui a changé depuis la dernière extraction, état gardé dans le lac).
Format : JSON lines, tel quel. Chemin : landing/<source>/<table>/ingest_date=<j>/batch=<id>.jsonl
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row
from pymongo import MongoClient

from jobs.common import BUCKET, s3_client

STATE_KEY = "_state/extract.json"

FULL = {  # table -> requête
    "postgres/customers": "SELECT id, name, email, created_at FROM orders.customers",
    "postgres/stock": "SELECT product_id, warehouse_id, quantity, low_stock_threshold, updated_at FROM inventory.stock",
    "postgres/warehouses": "SELECT id, name, capacity_units FROM inventory.warehouses",
}
INCREMENTAL = {  # table -> (requête, colonne de suivi)
    "postgres/orders": ("SELECT id, customer_id, status, total_cents, failure_reason, channel, created_at, updated_at "
                        "FROM orders.orders WHERE updated_at > %s", "updated_at"),
    "postgres/order_items": ("SELECT id, order_id, product_id, quantity, unit_price_cents, order_created_at "
                             "FROM orders.order_items WHERE order_created_at > %s", "order_created_at"),
    "postgres/payments": ("SELECT id, order_id, amount_cents, status, reason, created_at "
                          "FROM payments.payments WHERE created_at > %s", "created_at"),
}


def _read_state(s3) -> dict:
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=STATE_KEY)["Body"].read())
    except Exception:
        return {}


def _put(s3, key: str, rows: list) -> None:
    body = "\n".join(json.dumps(r, default=str, ensure_ascii=False) for r in rows).encode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)


def run(batch_id: str) -> dict:
    s3 = s3_client()
    state = _read_state(s3)
    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    counts: dict = {}

    def key(table: str) -> str:
        return f"landing/{table}/ingest_date={day}/batch={batch_id}.jsonl"

    with psycopg.connect(os.environ["LAKE_READER_DATABASE_URL"], row_factory=dict_row) as conn:
        for table, sql in FULL.items():
            rows = conn.execute(sql).fetchall()
            _put(s3, key(table), rows)
            counts[table] = len(rows)
        for table, (sql, col) in INCREMENTAL.items():
            since = state.get(table, "1970-01-01T00:00:00+00:00")
            rows = conn.execute(sql, (since,)).fetchall()
            if rows:
                _put(s3, key(table), rows)
                state[table] = max(r[col] for r in rows).isoformat()
            counts[table] = len(rows)

    with MongoClient(os.environ["MONGO_URL"], serverSelectionTimeoutMS=5000) as mongo:
        docs = list(mongo[os.getenv("MONGO_DB", "market")]["catalog"].find({}, {"_id": 0}))
        _put(s3, key("mongo/catalog"), docs)
        counts["mongo/catalog"] = len(docs)

    s3.put_object(Bucket=BUCKET, Key=STATE_KEY, Body=json.dumps(state).encode())
    return counts
