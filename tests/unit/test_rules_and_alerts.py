from datetime import datetime, timezone

from jobs import alerts
from payments_svc.rules import decide

T = datetime(2026, 12, 13, 10, 37, tzinfo=timezone.utc)


def test_paiement_refuse_au_dessus_de_200_euros():
    assert decide(20000) == ("SUCCEEDED", None)
    assert decide(20001) == ("FAILED", "AMOUNT_LIMIT_EXCEEDED")


def test_alerte_paiement_id_deterministe():
    a = alerts.payment_failed({"order_id": 12, "total_cents": 24999, "reason": "AMOUNT_LIMIT_EXCEEDED", "event_time": T})
    b = alerts.payment_failed({"order_id": 12, "total_cents": 24999, "reason": "AMOUNT_LIMIT_EXCEEDED", "event_time": T})
    assert a["alert_id"] == b["alert_id"] == "payment_failed-12"  # rejouer = même id = pas de doublon


def test_panier_abandonne():
    row = {"session_id": "s1", "customer_id": 3, "has_cart": True, "has_checkout": False, "products": [5, 2], "session_end": T}
    assert alerts.abandoned_cart(row)["type"] == "abandoned_cart"
    assert alerts.abandoned_cart({**row, "has_checkout": True}) is None
    assert alerts.abandoned_cart({**row, "has_cart": False}) is None


def test_rupture_et_rupture_proche():
    base = {"product_id": 4, "low_stock_threshold": 5, "event_time": T}
    assert alerts.stock({**base, "quantity": 6}) is None
    assert alerts.stock({**base, "quantity": 3})["type"] == "low_stock"
    out = alerts.stock({**base, "quantity": 0})
    assert out["type"] == "out_of_stock" and out["severity"] == "critical"


def test_saturation_entrepot_au_dessus_de_90_pourcent():
    row = {"warehouse_id": 3, "window_start": T, "fill_rate": 0.91}
    assert alerts.warehouse_saturation(row)["alert_id"] == "warehouse_saturation-3-202612131030"
    assert alerts.warehouse_saturation({**row, "fill_rate": 0.90}) is None


def test_pic_de_commandes():
    row = {"window_start": T, "orders_count": 150}
    assert alerts.order_spike(row, 120)["type"] == "order_spike"
    assert alerts.order_spike({**row, "orders_count": 10}, 120) is None
