"""Construction des alertes à partir des lignes calculées par Spark (fonctions pures, testées).

L'identifiant d'alerte est DÉTERMINISTE : rejouer un micro-batch produit le même id,
donc la base (clé primaire) refuse le doublon -> exactly-once côté alertes.
"""
from __future__ import annotations

from datetime import datetime

SATURATION = 0.90


def _bucket(ts: datetime, minutes: int = 10) -> str:
    return ts.strftime("%Y%m%d%H") + f"{(ts.minute // minutes) * minutes:02d}"


def payment_failed(row: dict) -> dict:
    return {
        "alert_id": f"payment_failed-{row['order_id']}", "type": "payment_failed", "severity": "warning",
        "entity": f"order:{row['order_id']}", "value": row.get("total_cents"), "event_time": row["event_time"],
        "message": f"Échec de paiement commande MKT-{row['order_id']:06d} "
                   f"({(row.get('total_cents') or 0) / 100:.2f} €, {row.get('reason') or 'refusé'})",
    }


def order_spike(row: dict, threshold: int) -> dict | None:
    if row["orders_count"] < threshold:
        return None
    return {
        "alert_id": f"order_spike-{row['window_start']:%Y%m%d%H%M}", "type": "order_spike", "severity": "warning",
        "entity": "orders", "value": row["orders_count"], "event_time": row["window_start"],
        "message": f"Pic de commandes : {row['orders_count']} commandes/min à {row['window_start']:%H:%M} (seuil {threshold})",
    }


def abandoned_cart(row: dict) -> dict | None:
    if not row["has_cart"] or row["has_checkout"]:
        return None
    products = ", ".join(str(p) for p in sorted(row.get("products") or []))
    # un visiteur de la boutique n'est identifié qu'au paiement : avant, il est anonyme
    who = f"client {row['customer_id']}" if row.get("customer_id") else "visiteur anonyme de la boutique"
    return {
        "alert_id": f"abandoned_cart-{row['session_id']}", "type": "abandoned_cart", "severity": "info",
        "entity": f"customer:{row.get('customer_id') or 'anonyme'}", "value": len(row.get("products") or []),
        "event_time": row["session_end"],
        "message": f"Panier abandonné ({who}, produits {products})",
    }


def stock(row: dict) -> dict | None:
    qty, threshold = row["quantity"], row["low_stock_threshold"]
    if qty > threshold:
        return None
    kind = "out_of_stock" if qty == 0 else "low_stock"
    return {
        "alert_id": f"{kind}-{row['product_id']}-{_bucket(row['event_time'])}", "type": kind,
        "severity": "critical" if qty == 0 else "warning", "entity": f"product:{row['product_id']}",
        "value": qty, "event_time": row["event_time"],
        "message": (f"Rupture de stock : produit {row['product_id']}" if qty == 0 else
                    f"Rupture proche : produit {row['product_id']} ({qty} restants, seuil {threshold})"),
    }


def warehouse_saturation(row: dict) -> dict | None:
    if row["fill_rate"] <= SATURATION:
        return None
    return {
        "alert_id": f"warehouse_saturation-{row['warehouse_id']}-{_bucket(row['window_start'])}",
        "type": "warehouse_saturation", "severity": "critical", "entity": f"warehouse:{row['warehouse_id']}",
        "value": round(row["fill_rate"] * 100, 1), "event_time": row["window_start"],
        "message": f"Entrepôt {row['warehouse_id']} rempli à {row['fill_rate'] * 100:.1f} % (> 90 %)",
    }
