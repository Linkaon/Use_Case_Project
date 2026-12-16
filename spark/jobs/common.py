"""Briques communes aux jobs Spark : session (Delta + S3/RustFS), chemins du lac, connexion analytics."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

BUCKET = os.getenv("LAKE_BUCKET", "lake")
LAKE = f"s3a://{BUCKET}"

# Les 4 zones du lac (nommage médaillon ↔ nommage du cahier des charges)
ZONES = {
    "landing": "raw",          # fichiers bruts tels qu'extraits (JSON lines)
    "bronze": "staging",       # Delta, typé, historisé, données personnelles pseudonymisées
    "silver": "curated",       # Delta, nettoyé, dédoublonné, contrôlé (qualité)
    "gold": "consumption",     # Delta, agrégats prêts pour les équipes (BI, catalogue, logistique)
}


def path(zone: str, table: str) -> str:
    return f"{LAKE}/{zone}/{table}"


def spark_session(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        # Stockage objet S3 compatible : RustFS
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://rustfs:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", ""))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", ""))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.jars.ivy", "/tmp/spark-ivy")
        .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def analytics_dsn() -> str:
    return os.environ["ANALYTICS_DATABASE_URL"]


def s3_client():
    import boto3

    return boto3.client(
        "s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://rustfs:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY"), aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
        region_name="us-east-1")


def ensure_bucket() -> None:
    """Crée le bucket du lac dans RustFS s'il n'existe pas (idempotent)."""
    s3 = s3_client()
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if BUCKET not in existing:
        s3.create_bucket(Bucket=BUCKET)
