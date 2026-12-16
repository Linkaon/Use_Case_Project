"""Monitoring du flux : un StreamingQueryListener exporte les métriques Spark vers Prometheus (:9108)."""
from __future__ import annotations

import json
import logging
import time

from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql.streaming import StreamingQueryListener

log = logging.getLogger("streaming.metrics")

INPUT_RATE = Gauge("spark_streaming_input_rows_per_second", "Messages lus par seconde", ["query"])
PROCESS_RATE = Gauge("spark_streaming_processed_rows_per_second", "Messages traités par seconde", ["query"])
BATCH_MS = Gauge("spark_streaming_batch_duration_ms", "Durée du dernier micro-batch", ["query"])
LAG = Gauge("spark_streaming_offsets_behind_latest", "Lag : messages Kafka pas encore lus", ["query"])
LAST_PROGRESS = Gauge("spark_streaming_last_progress_timestamp", "Horodatage du dernier progrès", ["query"])
BATCHES = Counter("spark_streaming_batches_total", "Micro-batches terminés", ["query"])
ROWS = Counter("spark_streaming_input_rows_total", "Messages lus", ["query"])
LATE = Counter("spark_streaming_rows_dropped_by_watermark_total", "Événements en retard écartés", ["query"])
FAILURES = Counter("spark_streaming_query_failures_total", "Requêtes streaming arrêtées sur erreur", ["query"])


def _offsets(raw) -> dict:
    if not raw:
        return {}
    try:
        return json.loads(raw) if isinstance(raw, str) else dict(raw)
    except (TypeError, ValueError):
        return {}


def kafka_lag(source) -> float:
    """lag = somme (dernier offset disponible - offset traité) sur toutes les partitions."""
    latest, end = _offsets(source.latestOffset), _offsets(source.endOffset)
    lag = 0
    for topic, partitions in latest.items():
        for partition, offset in partitions.items():
            lag += max(0, int(offset) - int(end.get(topic, {}).get(partition, 0)))
    return float(lag)


class PrometheusListener(StreamingQueryListener):
    def __init__(self):
        super().__init__()
        self.names: dict = {}

    def onQueryStarted(self, event):
        self.names[str(event.id)] = event.name or str(event.id)
        log.warning("Requête démarrée : %s", event.name)

    def onQueryProgress(self, event):
        p = event.progress
        name = p.name or str(p.id)
        INPUT_RATE.labels(name).set(p.inputRowsPerSecond or 0)
        PROCESS_RATE.labels(name).set(p.processedRowsPerSecond or 0)
        BATCH_MS.labels(name).set(p.batchDuration or 0)
        LAST_PROGRESS.labels(name).set(time.time())
        BATCHES.labels(name).inc()
        ROWS.labels(name).inc(p.numInputRows or 0)
        LAG.labels(name).set(sum(kafka_lag(s) for s in p.sources))
        for op in p.stateOperators or []:
            dropped = getattr(op, "numRowsDroppedByWatermark", 0) or 0
            if dropped:
                LATE.labels(name).inc(dropped)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        name = self.names.get(str(event.id), str(event.id))
        if event.exception:
            FAILURES.labels(name).inc()
            log.error("Requête %s arrêtée : %s", name, event.exception)


def start_metrics_server(port: int = 9108) -> None:
    start_http_server(port)
