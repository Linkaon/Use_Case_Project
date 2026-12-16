"""Parcours complet contre la plateforme démarrée (docker compose up). Lancer avec : E2E=1 pytest tests/e2e"""
import os
import time
import uuid
from pathlib import Path

import httpx
import pytest

pytestmark = [pytest.mark.e2e, pytest.mark.skipif(os.getenv("E2E") != "1", reason="E2E=1 requis")]
GATEWAY = os.getenv("GATEWAY_URL", "http://localhost:8080")
ENV_FILE = Path(__file__).resolve().parents[2] / ".env"
ENV = dict(line.split("=", 1) for line in ENV_FILE.read_text().splitlines() if "=" in line and not line.startswith("#")) \
    if ENV_FILE.exists() else {}


@pytest.fixture(scope="module")
def http():
    with httpx.Client(base_url=GATEWAY, timeout=30) as client:
        for _ in range(60):  # attend que la gateway soit prête
            try:
                if client.post("/v1/auth/login", json={"email": "x", "password": "y"}).status_code == 401:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(5)
        yield client


def token(http, email, var):
    r = http.post("/v1/auth/login", json={"email": email, "password": ENV[var]})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['access_token']}"}


def test_securite(http):
    assert http.get("/v1/orders").status_code == 401
    analyst = token(http, "analyst@market.local", "SEED_ANALYST_PASSWORD")
    assert http.get("/v1/orders", headers=analyst).status_code == 200
    assert http.post("/v1/orders", headers=analyst, json={"customer_id": 1, "items": [{"product_id": 1, "quantity": 1}]}).status_code == 403


def test_commande_idempotente_et_saga(http):
    admin = token(http, "admin@market.local", "SEED_ADMIN_PASSWORD")
    key = str(uuid.uuid4())
    body = {"customer_id": 1, "items": [{"product_id": 2, "quantity": 1}]}
    first = http.post("/v1/orders", headers={**admin, "Idempotency-Key": key}, json=body)
    second = http.post("/v1/orders", headers={**admin, "Idempotency-Key": key}, json=body)
    assert first.status_code == 201 and second.status_code == 200
    assert first.json()["id"] == second.json()["id"] and first.json()["status"] == "PAID"

    before = http.get("/v1/stock/17", headers=admin).json()["quantity"]
    failed = http.post("/v1/orders", headers=admin, json={"customer_id": 2, "items": [{"product_id": 17, "quantity": 1}]})
    assert failed.json()["status"] == "PAYMENT_FAILED"
    assert http.get("/v1/stock/17", headers=admin).json()["quantity"] == before  # stock rendu


def test_graphql_catalogue(http):
    analyst = token(http, "analyst@market.local", "SEED_ANALYST_PASSWORD")
    r = http.post("/v1/graphql", headers=analyst, json={"query": "{ product(productId: 5) { name attributes } }"})
    assert r.json()["data"]["product"]["attributes"]["pointure"]


def test_streaming_alimente_le_dashboard(http):
    admin = token(http, "admin@market.local", "SEED_ADMIN_PASSWORD")
    for _ in range(36):  # jusqu'à 3 min : le temps que Spark traite les premières fenêtres
        kpis = http.get("/v1/dashboard/summary", headers=admin).json()["kpis"]
        if kpis["orders_today"] > 0:
            break
        time.sleep(5)
    assert kpis["orders_today"] > 0 and kpis["freshness_seconds"] is not None


def test_boutique_publique_achat_visible_dans_le_back_office(http):
    """Un visiteur sans compte achète : la commande suit la saga et apparaît côté back-office (canal boutique)."""
    assert http.get("/").status_code == 200 and "Boutique" in http.get("/").text
    products = http.get("/v1/shop/products").json()  # public : pas de jeton
    product = next(p for p in products if p["available"] > 5 and p["price_cents"] <= 10000)
    admin = token(http, "admin@market.local", "SEED_ADMIN_PASSWORD")
    before = http.get(f"/v1/stock/{product['product_id']}", headers=admin).json()["quantity"]

    session = f"web-e2e-{uuid.uuid4().hex[:12]}"
    assert http.post("/v1/shop/events", json={"session_id": session, "type": "add_to_cart",
                                              "product_id": product["product_id"]}).status_code == 202
    r = http.post("/v1/shop/checkout", headers={"Idempotency-Key": session},
                  json={"customer": {"name": "Client Boutique", "email": "client.boutique@example.com"},
                        "session_id": session, "items": [{"product_id": product["product_id"], "quantity": 1}]})
    assert r.status_code == 201, r.text
    assert r.json()["ok"] and r.json()["status"] == "PAID"

    shop_orders = http.get("/v1/orders?channel=boutique&limit=5", headers=admin).json()["items"]
    assert r.json()["reference"] in [o["reference"] for o in shop_orders]
    assert http.get(f"/v1/stock/{product['product_id']}", headers=admin).json()["quantity"] <= before - 1
    # la boutique n'ouvre pas les routes protégées
    assert http.get("/v1/orders").status_code == 401
