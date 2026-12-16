"""Pipeline batch du lakehouse : landing (raw) -> bronze (staging) -> silver (curated) -> gold (consumption).

Quand une donnée change-t-elle de zone ?
- landing -> bronze : à chaque exécution, les fichiers du batch sont typés, horodatés et les données
  personnelles pseudonymisées (email -> customer_code). Bronze garde TOUT l'historique (append).
- bronze -> silver  : dédoublonnage (dernière version par clé) + contrôles qualité ; les lignes en
  erreur partent en quarantaine (silver/_quarantine/<table>). MERGE (upsert) dans silver.
- silver -> gold    : agrégats métier recalculés, prêts pour la BI, le catalogue et la logistique.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import yaml
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from jobs import quality
from jobs.common import BUCKET, LAKE, ZONES, path, s3_client

PII_SALT = os.getenv("PII_SALT", "")
CATALOG_META = yaml.safe_load(Path(__file__).with_name("catalog.yml").read_text(encoding="utf-8"))


def table_exists(spark: SparkSession, p: str) -> bool:
    return DeltaTable.isDeltaTable(spark, p)


def merge(spark: SparkSession, df: DataFrame, p: str, keys: list) -> None:
    """Upsert idempotent : rejouer le même batch ne crée pas de doublon."""
    if not table_exists(spark, p):
        df.write.format("delta").mode("overwrite").save(p)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forPath(spark, p).alias("t").merge(df.alias("s"), cond)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def pseudonymize(df: DataFrame) -> DataFrame:
    """RGPD : l'email est remplacé par un code (SHA-256 salé) dès la zone staging (bronze), le nom est supprimé."""
    return (df.withColumn("customer_code", F.sha2(F.concat(F.lit(PII_SALT), F.lower(F.trim("email"))), 256))
            .drop("email", "name"))


# ---------------------------------------------------------------------------
#  landing -> bronze
# ---------------------------------------------------------------------------
LANDING_TABLES = {
    "customers": "postgres/customers", "orders": "postgres/orders", "order_items": "postgres/order_items",
    "payments": "postgres/payments", "stock": "postgres/stock", "warehouses": "postgres/warehouses",
    "products": "mongo/catalog",
}


def to_bronze(spark: SparkSession, batch_id: str) -> dict:
    counts = {}
    for table, source in LANDING_TABLES.items():
        files = f"{LAKE}/landing/{source}/ingest_date=*/batch={batch_id}.jsonl"
        try:
            df = spark.read.option("mode", "PERMISSIVE").json(files)
        except Exception:  # pas de fichier pour ce batch (incrémental vide)
            continue
        if df.rdd.isEmpty():
            continue
        if table == "customers":
            df = pseudonymize(df)
        if table == "products" and "attributes" in df.columns:
            df = df.withColumn("attributes", F.to_json("attributes"))  # schéma souple -> JSON texte
        df = (df.withColumn("_batch_id", F.lit(batch_id))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.input_file_name()))
        df.write.format("delta").mode("append").option("mergeSchema", "true").save(path("bronze", table))
        counts[table] = df.count()
    return counts


# ---------------------------------------------------------------------------
#  bronze -> silver (+ qualité)
# ---------------------------------------------------------------------------
SILVER = {  # table -> (clés, colonne d'ordre pour garder la dernière version, typage)
    "customers": (["id"], "_ingested_at", {"id": "bigint", "created_at": "timestamp"}),
    "orders": (["id"], "updated_at", {"id": "bigint", "customer_id": "bigint", "total_cents": "bigint",
                                     "created_at": "timestamp", "updated_at": "timestamp"}),
    "order_items": (["id"], "_ingested_at", {"id": "bigint", "order_id": "bigint", "product_id": "bigint",
                                             "quantity": "int", "unit_price_cents": "bigint",
                                             "order_created_at": "timestamp"}),
    "payments": (["order_id"], "created_at", {"id": "bigint", "order_id": "bigint", "amount_cents": "bigint",
                                              "created_at": "timestamp"}),
    "products": (["product_id"], "_ingested_at", {"product_id": "bigint", "price_cents": "bigint"}),
    "stock": (["product_id"], "_ingested_at", {"product_id": "bigint", "warehouse_id": "bigint",
                                               "quantity": "bigint", "low_stock_threshold": "bigint"}),
    "warehouses": (["id"], "_ingested_at", {"id": "bigint", "capacity_units": "bigint"}),
}


def to_silver(spark: SparkSession, batch_id: str) -> list:
    report = []
    for table, (keys, order_col, types) in SILVER.items():
        src = path("bronze", table)
        if not table_exists(spark, src):
            continue
        df = spark.read.format("delta").load(src).where(F.col("_batch_id") == batch_id)
        if df.rdd.isEmpty():
            continue
        for col, typ in types.items():
            if col in df.columns:
                df = df.withColumn(col, F.col(col).cast(typ))
        if table == "customers":
            df = df.withColumnRenamed("id", "customer_id").withColumnRenamed("created_at", "customer_since")
            keys = ["customer_id"]
        df, duplicates = quality.deduplicate(df, keys, order_col)
        report.append({"table": table, "rule": "unique_key", "checked": df.count() + duplicates,
                       "failed": duplicates, "status": "OK" if duplicates == 0 else "DEDUP"})
        valid, invalid, rules = quality.check(df, table)
        report += rules
        valid = valid.drop("_source_file").withColumn("_curated_at", F.current_timestamp())
        if invalid.count():
            invalid.write.format("delta").mode("append").option("mergeSchema", "true").save(
                path("silver", f"_quarantine/{table}"))
        merge(spark, valid, path("silver", table), keys)
    report += events_to_silver(spark)
    return report


EVENT_SCHEMAS = {
    "order_events": ("orders-events", StructType([
        StructField("event_id", StringType()), StructField("type", StringType()), StructField("order_id", LongType()),
        StructField("customer_id", LongType()), StructField("total_cents", LongType()),
        StructField("status", StringType()), StructField("reason", StringType()), StructField("ts", StringType())])),
    "inventory_events": ("inventory-events", StructType([
        StructField("event_id", StringType()), StructField("type", StringType()), StructField("reason", StringType()),
        StructField("product_id", LongType()), StructField("warehouse_id", LongType()),
        StructField("quantity", LongType()), StructField("delta", LongType()),
        StructField("warehouse_units", LongType()), StructField("capacity_units", LongType()),
        StructField("ts", StringType())])),
    "click_events": ("clickstream-events", StructType([
        StructField("event_id", StringType()), StructField("session_id", StringType()),
        StructField("customer_id", LongType()), StructField("type", StringType()),
        StructField("product_id", LongType()), StructField("source", StringType()), StructField("ts", StringType())])),
}


def events_to_silver(spark: SparkSession) -> list:
    """Événements du flux (bronze/events) -> silver, des 2 derniers jours, dédoublonnés sur event_id."""
    src = path("bronze", "events")
    if not table_exists(spark, src):
        return []
    recent = spark.read.format("delta").load(src).where(F.col("ingest_date") >= F.date_sub(F.current_date(), 1))
    report = []
    for table, (topic, schema) in EVENT_SCHEMAS.items():
        df = (recent.where(F.col("topic") == topic)
              .select(F.from_json("value", schema).alias("e"), "kafka_ts").select("e.*", "kafka_ts")
              .withColumn("event_time", F.to_timestamp("ts")).drop("ts"))
        if df.rdd.isEmpty():
            continue
        df = df.where(F.col("event_id").isNotNull())
        df, duplicates = quality.deduplicate(df, ["event_id"], "kafka_ts")
        report.append({"table": table, "rule": "unique_event_id", "checked": df.count() + duplicates,
                       "failed": duplicates, "status": "OK" if duplicates == 0 else "DEDUP"})
        valid, invalid, rules = quality.check(df, table)
        report += rules
        if invalid.count():
            invalid.write.format("delta").mode("append").option("mergeSchema", "true").save(
                path("silver", f"_quarantine/{table}"))
        if table_exists(spark, path("silver", table)):
            (DeltaTable.forPath(spark, path("silver", table)).alias("t")
             .merge(valid.alias("s"), "t.event_id = s.event_id").whenNotMatchedInsertAll().execute())
        else:
            valid.write.format("delta").mode("overwrite").save(path("silver", table))
    return report


# ---------------------------------------------------------------------------
#  silver -> gold
# ---------------------------------------------------------------------------
PAID = ("PAID", "PREPARING", "DELIVERED")


def to_gold(spark: SparkSession) -> None:
    def silver(t):
        return spark.read.format("delta").load(path("silver", t))

    if not all(table_exists(spark, path("silver", t)) for t in ("orders", "order_items", "products")):
        return
    orders = silver("orders").where(F.col("status").isin(*PAID))
    items = silver("order_items")
    products = silver("products").select("product_id", "name", "category")
    lines = (items.join(orders.select(F.col("id").alias("order_id"), "created_at", "customer_id"), "order_id")
             .withColumn("revenue_cents", F.col("quantity") * F.col("unit_price_cents")))

    daily = (lines.join(products, "product_id", "left")
             .groupBy(F.to_date("created_at").alias("date"), "product_id", "name", "category")
             .agg(F.sum("quantity").alias("units"), F.sum("revenue_cents").alias("revenue_cents"),
                  F.countDistinct("order_id").alias("orders_count")))
    daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "daily_sales"))

    # Ventes par canal : distingue la boutique en ligne (clients réels) du simulateur et de l'historique
    all_orders = silver("orders")
    if "channel" not in all_orders.columns:  # lignes extraites avant l'ajout du canal
        all_orders = all_orders.withColumn("channel", F.lit("historique"))
    channel_sales = (all_orders.withColumn("channel", F.coalesce("channel", F.lit("historique")))
                     .groupBy(F.to_date("created_at").alias("date"), "channel")
                     .agg(F.count("*").alias("orders_count"),
                          F.sum(F.when(F.col("status").isin(*PAID), 1).otherwise(0)).alias("paid_orders"),
                          F.sum(F.when(F.col("status").isin(*PAID), F.col("total_cents")).otherwise(0)).alias("revenue_cents")))
    channel_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        path("gold", "channel_sales"))

    last7 = lines.where(F.col("created_at") >= F.current_timestamp() - F.expr("INTERVAL 7 DAYS"))
    product_sales = (last7.groupBy("product_id")
                     .agg(F.sum("quantity").alias("units_7d"), F.sum("revenue_cents").alias("revenue_cents_7d"))
                     .withColumn("rank", F.dense_rank().over(Window.orderBy(F.desc("revenue_cents_7d"))))
                     .withColumn("computed_at", F.current_timestamp().cast("string")))
    product_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        path("gold", "product_sales"))

    customers = silver("customers") if table_exists(spark, path("silver", "customers")) else None
    if customers is not None:
        kpis = (silver("orders").groupBy("customer_id")
                .agg(F.count("*").alias("orders_count"),
                     F.sum(F.when(F.col("status").isin(*PAID), F.col("total_cents")).otherwise(0)).alias("total_spent_cents"),
                     F.max("created_at").alias("last_order_at"))
                .join(customers.select("customer_id", "customer_code"), "customer_id")
                .drop("customer_id"))  # la BI ne voit que le code pseudonymisé
        kpis.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path("gold", "customer_kpis"))

    if table_exists(spark, path("silver", "stock")) and table_exists(spark, path("silver", "warehouses")):
        units = silver("stock").groupBy("warehouse_id").agg(F.sum("quantity").alias("units"))
        fill = (silver("warehouses").withColumnRenamed("id", "warehouse_id").join(units, "warehouse_id", "left")
                .fillna(0, ["units"])
                .withColumn("fill_rate", F.round(F.col("units") / F.col("capacity_units"), 4))
                .withColumn("status", F.when(F.col("fill_rate") > 0.9, "saturation_proche").otherwise("normal"))
                .withColumn("computed_at", F.current_timestamp()))
        if table_exists(spark, path("silver", "inventory_events")):
            peak = (silver("inventory_events").where(F.to_date("event_time") == F.current_date())
                    .groupBy("warehouse_id").agg(F.max(F.col("warehouse_units") / F.col("capacity_units")).alias("max_fill_rate_today")))
            fill = fill.join(peak, "warehouse_id", "left")
        fill.drop("_batch_id", "_ingested_at", "_curated_at").write.format("delta").mode("overwrite") \
            .option("overwriteSchema", "true").save(path("gold", "warehouse_fill"))


# ---------------------------------------------------------------------------
#  Maintenance, catalogue et rapport qualité
# ---------------------------------------------------------------------------
def optimize(spark: SparkSession) -> None:
    """Compaction des petits fichiers écrits toutes les 30 s par le streaming."""
    p = path("bronze", "events")
    if table_exists(spark, p):
        DeltaTable.forPath(spark, p).optimize().executeCompaction()


def build_catalog(spark: SparkSession) -> list:
    entries = []
    for name, meta in CATALOG_META["datasets"].items():
        zone, table = name.split(".", 1)
        p = path(zone, table)
        entry = {"dataset": name, "zone": zone, "zone_role": ZONES[zone], "path": p, "format": "delta",
                 "source": meta["source"], "owner": CATALOG_META["owners"].get(meta["owner"], meta["owner"]),
                 "description": meta["description"], "pii": meta.get("pii", "aucune")}
        if table_exists(spark, p):
            last = DeltaTable.forPath(spark, p).history(1).collect()[0]
            df = spark.read.format("delta").load(p)
            entry.update(rows=df.count(), delta_version=last["version"], updated_at=str(last["timestamp"]),
                         columns=[{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields])
        else:
            entry.update(rows=0, delta_version=None, updated_at=None, columns=[])
        entries.append(entry)
    return entries


def save_json(key: str, payload) -> None:
    s3_client().put_object(Bucket=BUCKET, Key=key,
                           Body=json.dumps(payload, default=str, ensure_ascii=False, indent=2).encode())


def run(spark: SparkSession, batch_id: str, extract_counts: dict) -> dict:
    bronze = to_bronze(spark, batch_id)
    report = to_silver(spark, batch_id)
    to_gold(spark)
    optimize(spark)
    catalog = build_catalog(spark)
    run_info = {"batch_id": batch_id, "finished_at": datetime.now(timezone.utc).isoformat(),
                "landing": extract_counts, "bronze": bronze, "quality": report,
                "quality_ko": [r for r in report if r["status"] == "KO"]}
    save_json("_catalog/catalog.json", catalog)
    save_json(f"_reports/quality/batch={batch_id}.json", run_info)
    save_json("_reports/quality/latest.json", run_info)
    return run_info
