"""Tests des transformations Spark (session locale ; nécessite Java et pyspark)."""
import os

import pytest

pyspark = pytest.importorskip("pyspark")
pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[1]").appName("tests")
               .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


def test_pseudonymisation_email(spark):
    os.environ["PII_SALT"] = "sel"
    from jobs import pipeline

    df = spark.createDataFrame([(1, "Léa", "Lea@Example.com")], "id int, name string, email string")
    out = pipeline.pseudonymize(df)
    assert "email" not in out.columns and "name" not in out.columns
    code = out.first()["customer_code"]
    assert len(code) == 64 and "lea" not in code


def test_qualite_quarantaine_et_doublons(spark):
    from jobs import quality

    df = spark.createDataFrame(
        [(1, 10, "PAID", 100, "2026-01-02"), (1, 10, "PAID", 100, "2026-01-01"),   # doublon (version ancienne)
         (2, None, "PAID", 50, "2026-01-01"),                                       # client manquant
         (3, 11, "UNKNOWN", -5, "2026-01-01")],                                     # statut et montant faux
        "id long, customer_id long, status string, total_cents long, updated_at string")
    dedup, removed = quality.deduplicate(df, ["id"], "updated_at")
    assert removed == 1
    valid, invalid, report = quality.check(dedup, "orders")
    assert valid.count() == 1 and invalid.count() == 2
    failed = {r["rule"]: r["failed"] for r in report}
    assert failed == {"id_not_null": 0, "customer_not_null": 1, "total_positive": 1, "status_known": 1}
