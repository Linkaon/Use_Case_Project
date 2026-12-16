"""Job Spark Structured Streaming (volet 4 — temps réel).

Lit Kafka (clickstream-events, orders-events, inventory-events), puis :
  1. bronze_events     : copie brute de tous les événements dans le lac (Delta, zone bronze)
  2. orders_kpi        : fenêtres d'1 min (watermark 2 min) -> commandes, CA, échecs ; alerte "pic"
  3. payment_alerts    : alerte à chaque échec de paiement
  4. abandoned_carts   : fenêtres de session (état) -> alerte "panier abandonné"
  5. stock_alerts      : alerte rupture proche / rupture
  6. warehouse_fill    : fenêtres glissantes 1 min / 30 s -> taux de remplissage, alerte > 90 %

Tolérance aux pannes : chaque requête a son checkpoint (/checkpoints/<nom>). Après un crash,
Spark relit les offsets Kafka du checkpoint et reprend là où il s'était arrêté.
"""
from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from jobs import alerts, sinks
from jobs.common import ensure_bucket, path, spark_session
from jobs.metrics import PrometheusListener, start_metrics_server

logging.basicConfig(level=logging.WARNING, format="%(asctime)s streaming %(levelname)s %(message)s")
log = logging.getLogger("streaming")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CHECKPOINTS = os.getenv("CHECKPOINT_DIR", "/checkpoints")
TRIGGER = os.getenv("STREAM_TRIGGER", "10 seconds")
SESSION_GAP = os.getenv("ABANDONED_CART_GAP", "2 minutes")
SPIKE_THRESHOLD = int(os.getenv("ORDER_SPIKE_THRESHOLD", "120"))

ORDER_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("type", StringType()),
    StructField("order_id", LongType()), StructField("customer_id", LongType()),
    StructField("total_cents", LongType()), StructField("status", StringType()),
    StructField("reason", StringType()), StructField("ts", StringType()),
])
CLICK_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("session_id", StringType()),
    StructField("customer_id", LongType()), StructField("type", StringType()),
    StructField("product_id", LongType()), StructField("source", StringType()), StructField("ts", StringType()),
])
INVENTORY_SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("type", StringType()), StructField("reason", StringType()),
    StructField("product_id", LongType()), StructField("warehouse_id", LongType()),
    StructField("quantity", LongType()), StructField("delta", LongType()),
    StructField("low_stock_threshold", LongType()), StructField("warehouse_units", LongType()),
    StructField("capacity_units", LongType()), StructField("ts", StringType()),
])


def kafka_source(spark, topics: str) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")   # 1er démarrage seulement ; ensuite : checkpoint
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 20000)  # back-pressure : taille max d'un micro-batch
            .load())


def parse(raw: DataFrame, schema: StructType) -> DataFrame:
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
            .select("e.*")
            .withColumn("event_time", F.to_timestamp("ts"))
            .where(F.col("event_time").isNotNull() & F.col("event_id").isNotNull()))


def start(df_writer, name: str):
    return (df_writer.queryName(name)
            .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
            .trigger(processingTime=TRIGGER)
            .start())


def main() -> None:
    ensure_bucket()
    spark = spark_session("market-streaming")
    start_metrics_server(int(os.getenv("METRICS_PORT", "9108")))
    spark.streams.addListener(PrometheusListener())

    # 1. Bronze : tout le flux brut, en Delta (exactly-once natif du puits Delta)
    raw = kafka_source(spark, "clickstream-events,orders-events,inventory-events,catalog-events")
    bronze = raw.select(
        "topic", "partition", "offset", F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"), F.col("timestamp").alias("kafka_ts"),
        F.to_date("timestamp").alias("ingest_date"), F.current_timestamp().alias("_ingested_at"))
    (bronze.writeStream.format("delta").outputMode("append").partitionBy("topic", "ingest_date")
     .option("checkpointLocation", f"{CHECKPOINTS}/bronze_events").queryName("bronze_events")
     .trigger(processingTime="30 seconds").start(path("bronze", "events")))

    # 2. KPI commandes par fenêtre d'1 minute. collect_set dédoublonne par order_id :
    #    un événement rejoué ou dupliqué n'est compté qu'une fois (exactly-once du comptage).
    orders = parse(kafka_source(spark, "orders-events"), ORDER_SCHEMA)
    paid = F.when(F.col("type") == "order_paid", F.struct("order_id", "total_cents"))
    kpi = (orders.withWatermark("event_time", "2 minutes")
           .groupBy(F.window("event_time", "1 minute"))
           .agg(F.collect_set(F.when(F.col("type") == "order_created", F.col("order_id"))).alias("created"),
                F.collect_set(paid).alias("paid"),
                F.collect_set(F.when(F.col("type") == "payment_failed", F.col("order_id"))).alias("failed"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   F.size("created").alias("orders_count"), F.size("paid").alias("paid_count"),
                   F.expr("aggregate(paid, 0L, (acc, x) -> acc + x.total_cents)").alias("revenue_cents"),
                   F.size("failed").alias("failed_payments")))

    def on_kpi(batch: DataFrame, _batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        sinks.upsert_orders_window(rows)
        sinks.insert_alerts(spark, filter(None, (alerts.order_spike(r, SPIKE_THRESHOLD) for r in rows)))

    start(kpi.writeStream.outputMode("update").foreachBatch(on_kpi), "orders_kpi")

    # 3. Échecs de paiement (sans état)
    failed = orders.where(F.col("type") == "payment_failed").select("order_id", "total_cents", "reason", "event_time")

    def on_failed(batch: DataFrame, _batch_id: int) -> None:
        sinks.insert_alerts(spark, (alerts.payment_failed(r.asDict()) for r in batch.collect()))

    start(failed.writeStream.foreachBatch(on_failed), "payment_alerts")

    # 4. Paniers abandonnés : fenêtre de SESSION par visiteur (état conservé jusqu'au watermark)
    clicks = (parse(kafka_source(spark, "clickstream-events"), CLICK_SCHEMA)
              .where((F.col("source") == "website") & F.col("session_id").isNotNull()))
    sessions = (clicks.withWatermark("event_time", "1 minute")
                .groupBy(F.session_window("event_time", SESSION_GAP), "session_id")
                .agg(F.max(F.col("type") == "add_to_cart").alias("has_cart"),
                     F.max(F.col("type") == "checkout").alias("has_checkout"),
                     F.first("customer_id", ignorenulls=True).alias("customer_id"),
                     F.collect_set(F.when(F.col("type") == "add_to_cart", F.col("product_id"))).alias("products"))
                .select("session_id", "customer_id", "has_cart", "has_checkout", "products",
                        F.col("session_window.end").alias("session_end")))

    def on_sessions(batch: DataFrame, _batch_id: int) -> None:
        sinks.insert_alerts(spark, filter(None, (alerts.abandoned_cart(r.asDict()) for r in batch.collect())))

    start(sessions.writeStream.outputMode("append").foreachBatch(on_sessions), "abandoned_carts")

    # 5. Ruptures de stock (sans état)
    inventory = parse(kafka_source(spark, "inventory-events"), INVENTORY_SCHEMA)
    low = inventory.where(F.col("quantity") <= F.col("low_stock_threshold")).select(
        "product_id", "quantity", "low_stock_threshold", "event_time")

    def on_low(batch: DataFrame, _batch_id: int) -> None:
        sinks.insert_alerts(spark, filter(None, (alerts.stock(r.asDict()) for r in batch.collect())))

    start(low.writeStream.foreachBatch(on_low), "stock_alerts")

    # 6. Remplissage des entrepôts : fenêtre glissante 1 min, toutes les 30 s
    fill = (inventory.withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", "1 minute", "30 seconds"), "warehouse_id")
            .agg(F.max_by("warehouse_units", "event_time").alias("units"),
                 F.max("capacity_units").alias("capacity_units"))
            .select("warehouse_id", F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"), "units", "capacity_units",
                    (F.col("units") / F.col("capacity_units")).alias("fill_rate")))

    def on_fill(batch: DataFrame, _batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        sinks.upsert_warehouse_fill(rows)
        sinks.insert_alerts(spark, filter(None, (alerts.warehouse_saturation(r) for r in rows)))

    start(fill.writeStream.outputMode("update").foreachBatch(on_fill), "warehouse_fill")

    log.warning("6 requêtes streaming démarrées (checkpoints dans %s)", CHECKPOINTS)
    spark.streams.awaitAnyTermination()  # une requête en échec -> le conteneur redémarre et reprend


if __name__ == "__main__":
    main()
