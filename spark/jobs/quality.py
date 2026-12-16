"""Contrôles qualité automatiques : règles par table, mise en quarantaine des lignes en erreur."""
from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# table -> [(nom de la règle, expression SQL VRAIE quand la ligne est valide)]
RULES = {
    "orders": [
        ("id_not_null", "id IS NOT NULL"),
        ("customer_not_null", "customer_id IS NOT NULL"),
        ("total_positive", "total_cents >= 0"),
        ("status_known", "status IN ('PENDING','PAID','PREPARING','PAYMENT_FAILED','DELIVERED','CANCELLED')"),
    ],
    "order_items": [
        ("product_not_null", "product_id IS NOT NULL"),
        ("quantity_range", "quantity BETWEEN 1 AND 100"),
        ("price_positive", "unit_price_cents >= 0"),
    ],
    "payments": [
        ("amount_positive", "amount_cents > 0"),
        ("status_known", "status IN ('SUCCEEDED','FAILED')"),
    ],
    "customers": [
        ("code_not_null", "customer_code IS NOT NULL"),
    ],
    "products": [
        ("name_not_null", "name IS NOT NULL AND length(name) > 0"),
        ("price_positive", "price_cents >= 0"),
        ("price_reasonable", "price_cents < 1000000"),
    ],
    "stock": [
        ("quantity_positive", "quantity >= 0"),
        ("warehouse_not_null", "warehouse_id IS NOT NULL"),
    ],
    "warehouses": [("capacity_positive", "capacity_units > 0")],
    "order_events": [("order_not_null", "order_id IS NOT NULL"), ("time_not_null", "event_time IS NOT NULL")],
    "inventory_events": [("product_not_null", "product_id IS NOT NULL"), ("quantity_positive", "quantity >= 0")],
    "click_events": [("session_not_null", "session_id IS NOT NULL"), ("time_not_null", "event_time IS NOT NULL"),
                     ("product_valid", "product_id IS NULL OR product_id > 0")],
}


def deduplicate(df: DataFrame, keys: list, order_col: str) -> tuple[DataFrame, int]:
    """Garde la version la plus récente de chaque clé. Renvoie (df, nombre de doublons retirés)."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    ranked = df.withColumn("_rn", F.row_number().over(w))
    total = df.count()
    kept = ranked.where("_rn = 1").drop("_rn")
    return kept, total - kept.count()


def check(df: DataFrame, table: str) -> tuple[DataFrame, DataFrame, list]:
    """Sépare lignes valides / lignes en quarantaine (avec la liste des règles violées)."""
    rules = RULES.get(table, [])
    if not rules:
        return df, df.limit(0), []
    errors = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) for name, expr in rules]))
    flagged = df.withColumn("_dq_errors", errors).cache()
    valid = flagged.where(F.size("_dq_errors") == 0).drop("_dq_errors")
    invalid = flagged.where(F.size("_dq_errors") > 0).withColumn("_dq_checked_at", F.current_timestamp())
    total = flagged.count()
    report = []
    for name, _ in rules:
        failed = flagged.where(F.array_contains("_dq_errors", name)).count()
        report.append({"table": table, "rule": name, "checked": total, "failed": failed,
                       "status": "OK" if failed == 0 else "KO"})
    return valid, invalid, report


def union_all(dfs: list) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
