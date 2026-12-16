"""Observabilité commune : logs JSON, métriques Prometheus, traces OpenTelemetry, /health."""
from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

from fastapi import FastAPI, Request, Response
from opentelemetry import trace
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

REQUESTS = Counter("http_requests_total", "Requêtes HTTP", ["service", "method", "route", "status"])
LATENCY = Histogram(
    "http_request_duration_seconds", "Durée des requêtes HTTP", ["service", "method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)

_STD_ATTRS = set(vars(logging.makeLogRecord({})).keys()) | {"message", "asctime"}


class JsonFormatter(logging.Formatter):
    """Une ligne JSON par log, avec trace_id pour relier logs et traces (Jaeger)."""

    def __init__(self, service: str):
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "ts": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "service": self.service,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:
            entry["trace_id"] = format(ctx.trace_id, "032x")
            entry["span_id"] = format(ctx.span_id, "016x")
        for key, value in record.__dict__.items():
            if key not in _STD_ATTRS and not key.startswith("_"):
                entry[key] = value
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str, ensure_ascii=False)


def setup_logging(service: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(os.getenv("LOG_LEVEL", "INFO"))
    logging.getLogger("uvicorn.access").disabled = True  # remplacé par notre log d'accès JSON


def setup_tracing(app: FastAPI, service: str) -> None:
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    if not endpoint:
        return
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=f"{endpoint}/v1/traces")))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app, excluded_urls="health,metrics")
    HTTPXClientInstrumentor().instrument()


def setup_observability(app: FastAPI, service: str) -> None:
    setup_logging(service)
    setup_tracing(app, service)
    access_log = logging.getLogger("market.access")

    @app.middleware("http")
    async def metrics_middleware(request: Request, call_next):
        start = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = request.scope.get("route")
            path = getattr(route, "path", None) or ("/graphql" if "graphql" in request.url.path else "unmatched")
            if path not in ("/metrics", "/health"):
                elapsed = time.perf_counter() - start
                REQUESTS.labels(service, request.method, path, str(status)).inc()
                LATENCY.labels(service, request.method, path).observe(elapsed)
                principal = getattr(request.state, "principal", None)
                access_log.info(
                    f"{request.method} {request.url.path} {status}",
                    extra={"event": "http_access", "method": request.method, "path": request.url.path,
                           "status": status, "duration_ms": round(elapsed * 1000, 1),
                           "user": getattr(principal, "sub", None), "roles": getattr(principal, "roles", None)},
                )

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/health", include_in_schema=False)
    def health() -> dict:
        return {"status": "ok", "service": service}


def load_contract(app: FastAPI, path: str) -> None:
    """Contract-first : /docs affiche le contrat OpenAPI écrit à la main (pas celui généré)."""
    import yaml

    with open(path, encoding="utf-8") as fh:
        contract = yaml.safe_load(fh)
    app.openapi = lambda: contract  # type: ignore[method-assign]

    @app.get("/openapi.yaml", include_in_schema=False)
    def openapi_yaml() -> Response:
        with open(path, encoding="utf-8") as fh:
            return Response(fh.read(), media_type="application/yaml")
