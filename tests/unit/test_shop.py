"""Boutique publique : validation des entrées, enchaînement client -> commande, idempotence, pannes."""
import httpx
import pytest
from market_common.resilience import CircuitOpenError
from shop_svc import main as shop


class FakeResponse:
    def __init__(self, status_code: int, body: dict):
        self.status_code, self._body = status_code, body

    def json(self):
        return self._body


class FakeOrders:
    """Simule orders-api : client retrouvé par email, commande payée si total <= 200 €."""

    def __init__(self, down: bool = False):
        self.calls, self.orders, self.down = [], {}, down

    async def request(self, method, url, json=None, headers=None):
        self.calls.append((method, url, json, headers))
        if self.down:
            raise CircuitOpenError("orders")
        if url == "/v1/customers":
            return FakeResponse(201, {"id": 42, "name": json["name"]})
        key = headers["Idempotency-Key"]
        if key in self.orders:
            return FakeResponse(200, self.orders[key])
        total = sum(i["quantity"] * 15000 for i in json["items"])
        status = "PAID" if total <= 20000 else "PAYMENT_FAILED"
        order = {"id": len(self.orders) + 1, "reference": f"MKT-{len(self.orders) + 1:06d}", "status": status,
                 "failure_reason": None if status == "PAID" else "AMOUNT_LIMIT_EXCEEDED",
                 "total_cents": total, "created_at": "2026-12-15T10:00:00Z",
                 "items": [{**i, "unit_price_cents": 15000} for i in json["items"]]}
        self.orders[key] = order
        return FakeResponse(201, order)


@pytest.fixture
def published(monkeypatch):
    sent = []

    async def publish(topic, key, event):
        sent.append((topic, event))
    monkeypatch.setattr(shop.events, "publish", publish)
    return sent


def client():
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=shop.app), base_url="http://shop")


BODY = {"customer": {"name": "Léa", "email": "lea@example.com"}, "items": [{"product_id": 3, "quantity": 1}],
        "session_id": "web-session-123"}


async def test_achat_reussi_puis_rejeu_sans_double_paiement(published):
    shop.clients["orders"] = fake = FakeOrders()
    async with client() as c:
        first = await c.post("/v1/shop/checkout", json=BODY, headers={"Idempotency-Key": "panier-0001"})
        again = await c.post("/v1/shop/checkout", json=BODY, headers={"Idempotency-Key": "panier-0001"})
    assert first.status_code == 201 and first.json()["ok"] and first.json()["reference"] == "MKT-000001"
    assert again.status_code == 200 and again.json()["reference"] == "MKT-000001"
    assert len(fake.orders) == 1
    # la commande passe par orders-api avec le client retrouvé et une clé d'idempotence dérivée
    order_call = [c for c in fake.calls if c[1] == "/v1/orders"][0]
    assert order_call[2]["customer_id"] == 42 and order_call[3]["Idempotency-Key"] == "shop-panier-0001"
    # le checkout est publié dans Kafka (la session n'est plus un panier abandonné)
    assert any(e["type"] == "checkout" and e["session_id"] == "web-session-123" for _, e in published)


async def test_paiement_refuse_au_dela_de_200_euros(published):
    shop.clients["orders"] = FakeOrders()
    body = {**BODY, "items": [{"product_id": 3, "quantity": 2}]}
    async with client() as c:
        r = await c.post("/v1/shop/checkout", json=body, headers={"Idempotency-Key": "panier-0002"})
    assert r.status_code == 201 and not r.json()["ok"] and "200 €" in r.json()["message"]


async def test_service_indisponible_503(published):
    shop.clients["orders"] = FakeOrders(down=True)
    async with client() as c:
        r = await c.post("/v1/shop/checkout", json=BODY, headers={"Idempotency-Key": "panier-0003"})
    assert r.status_code == 503


@pytest.mark.parametrize("body,headers", [
    (BODY, {}),                                                                  # Idempotency-Key obligatoire
    ({**BODY, "items": []}, {"Idempotency-Key": "panier-0004"}),                 # panier vide
    ({**BODY, "items": [{"product_id": 1, "quantity": 11}]}, {"Idempotency-Key": "panier-0005"}),  # quantité max 10
    ({**BODY, "customer": {"name": "x", "email": "pas-un-email"}}, {"Idempotency-Key": "panier-0006"}),
])
async def test_entrees_invalides_422(published, body, headers):
    shop.clients["orders"] = FakeOrders()
    async with client() as c:
        r = await c.post("/v1/shop/checkout", json=body, headers=headers)
    assert r.status_code == 422


async def test_evenement_de_navigation_publie_dans_kafka(published):
    async with client() as c:
        ok = await c.post("/v1/shop/events", json={"session_id": "web-session-123", "type": "add_to_cart", "product_id": 4})
        bad = await c.post("/v1/shop/events", json={"session_id": "web-session-123", "type": "purchase"})
    assert ok.status_code == 202 and bad.status_code == 422
    topic, event = published[-1]
    assert topic == "clickstream-events" and event["source"] == "website" and event["channel"] == "boutique"


def test_disponibilite_affichee():
    p = {"productId": 1, "name": "A", "category": "Sport", "priceCents": 100}
    assert shop.to_shop_product({**p, "stock": {"quantity": 0, "lowStock": True}})["availability"] == "rupture"
    assert shop.to_shop_product({**p, "stock": {"quantity": 3, "lowStock": True}})["availability"] == "bientot_epuise"
    assert shop.to_shop_product({**p, "stock": {"quantity": 50, "lowStock": False}})["availability"] == "en_stock"
