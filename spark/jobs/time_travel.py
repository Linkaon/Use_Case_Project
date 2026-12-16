"""Démo Delta Lake : historique, lecture d'une ancienne version (time travel) et restauration.

    python -m jobs.time_travel gold/product_sales              # historique + comparaison v0 / dernière
    python -m jobs.time_travel gold/product_sales --restore 0  # revient à la version 0
"""
from __future__ import annotations

import argparse

from delta.tables import DeltaTable

from jobs.common import LAKE, spark_session


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("table", help="ex. gold/product_sales ou silver/products")
    parser.add_argument("--version", type=int, default=0)
    parser.add_argument("--restore", type=int, default=None)
    args = parser.parse_args()

    spark = spark_session("market-time-travel")
    p = f"{LAKE}/{args.table}"
    table = DeltaTable.forPath(spark, p)
    print("\n=== Historique (DESCRIBE HISTORY) ===")
    table.history(10).select("version", "timestamp", "operation", "operationMetrics.numOutputRows").show(truncate=False)

    print(f"\n=== Version {args.version} (versionAsOf) ===")
    spark.read.format("delta").option("versionAsOf", args.version).load(p).show(10, truncate=False)
    print("\n=== Version actuelle ===")
    spark.read.format("delta").load(p).show(10, truncate=False)

    if args.restore is not None:
        table.restoreToVersion(args.restore)
        print(f"\nTable restaurée à la version {args.restore}. Nouvel historique :")
        table.history(3).select("version", "timestamp", "operation").show(truncate=False)


if __name__ == "__main__":
    main()
