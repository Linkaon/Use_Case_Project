"""Configuration commune des tests : chemins et variables d'environnement factices (aucun secret réel)."""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "services"), str(ROOT / "spark")]

os.environ.setdefault("JWT_SECRET", "test-secret-for-unit-tests-only-0123456789")
os.environ.setdefault("SERVICE_API_KEYS", "orders-svc:key-orders,catalog-svc:key-catalog")
os.environ.setdefault("DATABASE_URL", "postgresql://test:test@localhost:5432/test")
os.environ.setdefault("ORDERS_API_KEY", "key-orders")
os.environ.setdefault("CATALOG_API_KEY", "key-catalog")
for var in ("CATALOG_URL", "INVENTORY_URL", "PAYMENTS_URL", "PROMETHEUS_URL"):
    os.environ.setdefault(var, "http://localhost:1")
os.environ.setdefault("MONGO_URL", "mongodb://localhost:1")
