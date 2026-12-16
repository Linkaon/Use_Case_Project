"""Orchestrateur batch : extraction (landing) puis pipeline Spark, toutes les BATCH_INTERVAL_SECONDS.

    python -m jobs.run_batch            # en boucle (service spark-batch)
    python -m jobs.run_batch --once     # une seule exécution (démo / CI)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone

from jobs import extract, pipeline
from jobs.common import ensure_bucket, spark_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s batch %(levelname)s %(message)s")
log = logging.getLogger("batch")


def run_once(spark) -> dict:
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    counts = extract.run(batch_id)
    log.info("Landing %s : %s", batch_id, counts)
    info = pipeline.run(spark, batch_id, counts)
    summary = {r["table"] + "." + r["rule"]: r["failed"] for r in info["quality"] if r["failed"]}
    log.info("Batch %s terminé. Bronze=%s Anomalies=%s", batch_id, info["bronze"], json.dumps(summary))
    return info


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    interval = int(os.getenv("BATCH_INTERVAL_SECONDS", "300"))
    ensure_bucket()
    spark = spark_session("market-batch")
    while True:
        try:
            run_once(spark)
        except Exception:
            log.exception("Échec du batch (nouvel essai au prochain cycle)")
            if args.once:
                raise
        if args.once:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
