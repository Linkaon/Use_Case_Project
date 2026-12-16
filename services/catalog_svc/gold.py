"""Lecture de la zone Gold du data lake (table Delta `gold/product_sales`) avec delta-rs (Rust).

Le catalogue n'interroge pas Spark : il lit directement la table Delta sur RustFS (S3),
avec un cache de 60 s. Si la table n'existe pas encore (pipeline batch pas encore passé),
on renvoie un résultat vide : le catalogue reste disponible.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time

log = logging.getLogger("catalog.gold")
_CACHE: dict = {"at": 0.0, "rows": {}}
TTL = 60


def _storage_options() -> dict:
    return {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://rustfs:9000"),
        "AWS_ACCESS_KEY_ID": os.getenv("S3_ACCESS_KEY", ""),
        "AWS_SECRET_ACCESS_KEY": os.getenv("S3_SECRET_KEY", ""),
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def _read() -> dict[int, dict]:
    from deltalake import DeltaTable

    uri = f"s3://{os.getenv('LAKE_BUCKET', 'lake')}/gold/product_sales"
    table = DeltaTable(uri, storage_options=_storage_options())
    rows = table.to_pyarrow_table().to_pylist()
    return {int(r["product_id"]): r for r in rows}


async def product_sales() -> dict[int, dict]:
    if time.monotonic() - _CACHE["at"] < TTL:
        return _CACHE["rows"]
    try:
        rows = await asyncio.to_thread(_read)
    except Exception as exc:  # table absente ou lac indisponible : mode dégradé
        log.info("gold indisponible", extra={"error": str(exc)[:200]})
        rows = _CACHE["rows"]
    _CACHE.update(at=time.monotonic(), rows=rows)
    return rows
