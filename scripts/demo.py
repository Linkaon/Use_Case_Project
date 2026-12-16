#!/usr/bin/env python3
"""Scénarios de démonstration pour la soutenance (Python standard, fonctionne sous Windows/macOS/Linux).

    python scripts/demo.py auth          # 401 sans jeton, 401 jeton expiré, 403 mauvais rôle, 201 bon rôle
    python scripts/demo.py idempotence   # même Idempotency-Key deux fois -> une seule commande
    python scripts/demo.py saga          # paiement > 200 € refusé -> stock rendu
    python scripts/demo.py breaker       # panne du paiement -> circuit breaker ouvert -> réponses rapides
    python scripts/demo.py saturation    # livraison à Marseille -> entrepôt > 90 % -> alerte
    python scripts/demo.py graphql       # requête et mutation GraphQL (rôles)
    python scripts/demo.py checkpoint    # crash du streaming Spark en direct -> reprise sans perte ni doublon
    python scripts/demo.py exactly-once  # compare les comptes Spark et la base minute par minute
    python scripts/demo.py boutique      # achats dans la boutique publique -> KPI, alertes, canal « boutique »
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GATEWAY = "http://localhost:8080"
ENV = dict(line.split("=", 1) for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines()
           if "=" in line and not line.lstrip().startswith("#"))


def call(method: str, path: str, body=None, token: str | None = None, headers: dict | None = None):
    h = {"Content-Type": "application/json", **(headers or {})}
    if token:
        h["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(GATEWAY + path, method=method, headers=h,
                                 data=json.dumps(body).encode() if body is not None else None)
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            status, raw = r.status, r.read()
    except urllib.error.HTTPError as e:
        status, raw = e.code, e.read()
    elapsed = (time.perf_counter() - start) * 1000
    try:
        data = json.loads(raw) if raw else None
    except ValueError:
        data = raw.decode(errors="replace")
    return status, data, elapsed


_TOKENS: dict = {}


def login(email: str, password_var: str) -> str:
    if email in _TOKENS:
        return _TOKENS[email]
    status, data, _ = call("POST", "/v1/auth/login", {"email": email, "password": ENV[password_var]})
    assert status == 200, f"login {email} : {status} {data}"
    _TOKENS[email] = data["access_token"]
    return _TOKENS[email]


def admin() -> str:
    return login("admin@market.local", "SEED_ADMIN_PASSWORD")


def show(label: str, status, data=None, elapsed=None) -> None:
    extra = f" ({elapsed:.0f} ms)" if elapsed is not None else ""
    print(f"  {label:<55} -> HTTP {status}{extra}")
    if data is not None:
        print("     ", json.dumps(data, ensure_ascii=False, default=str)[:220])


def expired_token() -> str:
    """Fabrique un JWT signé mais expiré (pour montrer le 401 'Jeton expiré')."""
    b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()  # noqa: E731
    now = int(time.time())
    header = b64(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    payload = b64(json.dumps({"sub": "1", "roles": ["admin"], "type": "access", "iss": "market-auth",
                              "iat": now - 3600, "exp": now - 60}).encode())
    sig = hmac.new(ENV["JWT_SECRET"].encode(), f"{header}.{payload}".encode(), hashlib.sha256).digest()
    return f"{header}.{payload}.{b64(sig)}"


ORDER = {"customer_id": 1, "items": [{"product_id": 2, "quantity": 1}]}


def demo_auth() -> None:
    print("Authentification (gateway) et autorisation (service) :")
    show("GET /v1/orders sans jeton", *call("GET", "/v1/orders")[:2])
    show("GET /v1/orders avec un jeton expiré", *call("GET", "/v1/orders", token=expired_token())[:2])
    analyst = login("analyst@market.local", "SEED_ANALYST_PASSWORD")
    show("GET /v1/orders en analyst", call("GET", "/v1/orders?limit=1", token=analyst)[0])
    show("POST /v1/orders en analyst (rôle insuffisant)", *call("POST", "/v1/orders", ORDER, token=analyst)[:2])
    show("POST /v1/orders en admin", *call("POST", "/v1/orders", ORDER, token=admin())[:2])
    catalog = login("catalog@market.local", "SEED_CATALOG_PASSWORD")
    show("GET /v1/warehouses en catalog_manager (interdit)", *call("GET", "/v1/warehouses", token=catalog)[:2])
    show("POST /v1/admin/users en analyst (interdit)", *call("POST", "/v1/admin/users",
         {"email": "x@market.local", "password": "12345678", "roles": ["analyst"]}, token=analyst)[:2])
    print("  -> chaque refus est tracé dans les logs : docker compose logs orders-api | grep access_denied")


def demo_idempotence() -> None:
    token, key = admin(), f"demo-{uuid.uuid4()}"
    s1, d1, _ = call("POST", "/v1/orders", ORDER, token=token, headers={"Idempotency-Key": key})
    s2, d2, _ = call("POST", "/v1/orders", ORDER, token=token, headers={"Idempotency-Key": key})
    show("1er envoi", s1, {"id": d1["id"], "status": d1["status"]})
    show("2e envoi, même Idempotency-Key", s2, {"id": d2["id"], "status": d2["status"]})
    print("  -> même commande, stock réservé et paiement encaissé une seule fois" if d1["id"] == d2["id"] else "  !! KO")


def stock_of(token: str, product_id: int) -> int:
    return call("GET", f"/v1/stock/{product_id}", token=token)[1]["quantity"]


def demo_saga() -> None:
    token = admin()
    before = stock_of(token, 17)
    status, order, _ = call("POST", "/v1/orders", {"customer_id": 3, "items": [{"product_id": 17, "quantity": 1}]}, token=token)
    after = stock_of(token, 17)
    show("Commande d'un écran à 329,99 € (> 200 €)", status, {k: order.get(k) for k in ("reference", "status", "failure_reason")})
    print(f"  stock du produit 17 : avant={before}  après={after}  -> {'stock rendu (compensation)' if before == after else 'KO'}")
    print("  étapes : réserve stock -> paiement refusé -> release stock -> PAYMENT_FAILED")


def demo_breaker() -> None:
    token = admin()
    print("Panne simulée du service Paiement (100 % d'erreurs 503) :")
    call("PUT", "/v1/payments/chaos", {"error_rate": 1}, token=token)
    try:
        for i in range(1, 9):
            status, order, ms = call("POST", "/v1/orders", ORDER, token=token)
            show(f"commande {i}", status, {"status": order.get("status"), "raison": order.get("failure_reason")}, ms)
        print("  -> les premières attendent les retries (~800 ms), puis le circuit s'ouvre : réponse immédiate")
        print("     (Grafana : panneau 'Circuit breakers' ; Prometheus : alerte CircuitBreakerOpen)")
    finally:
        call("PUT", "/v1/payments/chaos", {"error_rate": 0}, token=token)
    print("Panne réparée. Le circuit passe en semi-ouvert après 15 s puis se referme au premier succès.")


def demo_saturation() -> None:
    logistics = login("logistics@market.local", "SEED_LOGISTICS_PASSWORD")
    _, warehouses, _ = call("GET", "/v1/warehouses", token=logistics)
    w = next(x for x in warehouses if x["id"] == 3)
    free = w["capacity_units"] - w["units"]
    deliver = max(1, int(free * 0.6))
    q = stock_of(logistics, 20)
    status, data, _ = call("PUT", "/v1/inventory/20", {"quantity": q + deliver}, token=logistics)
    show(f"Livraison de {deliver} valises à Marseille-Sud ({w['fill_rate']*100:.1f} % avant)", status, data)
    _, warehouses, _ = call("GET", "/v1/warehouses", token=logistics)
    w = next(x for x in warehouses if x["id"] == 3)
    print(f"  remplissage en base : {w['fill_rate']*100:.1f} % ({w['status']})")
    print("  -> l'événement part dans Kafka ; Spark calcule la fenêtre et lève l'alerte 'warehouse_saturation'")
    print("     sous ~20 s (onglet Logistique + panneau Alertes en direct).")
    status, data, _ = call("PUT", "/v1/inventory/20", {"quantity": q + deliver + free}, token=logistics)
    show("Livraison qui ferait déborder l'entrepôt", status, data)


def demo_graphql() -> None:
    q = "{ products(category: \"Audio\") { productId name priceCents attributes stock { quantity } salesStats { unitsSold7d rank } } }"
    for who, var in (("analyst@market.local", "SEED_ANALYST_PASSWORD"), ("catalog@market.local", "SEED_CATALOG_PASSWORD")):
        token = login(who, var)
        show(f"Requête catalogue en {who.split('@')[0]}", *call("POST", "/v1/graphql", {"query": q}, token=token)[:2])
        m = 'mutation { updateProduct(productId: 1, input: {priceCents: 7499}) { productId priceCents } }'
        show(f"Mutation de prix en {who.split('@')[0]}", *call("POST", "/v1/graphql", {"query": m}, token=token)[:2])


def compose(*args: str) -> str:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True).stdout


def exactly_once_sql() -> str:
    return """
SELECT to_char(m.minute, 'HH24:MI') AS minute, m.orders_db, w.orders_count AS orders_spark,
       m.paid_db, w.paid_count AS paid_spark,
       CASE WHEN m.orders_db = w.orders_count THEN 'OK' ELSE 'ECART' END AS resultat
  FROM (SELECT date_trunc('minute', o.created_at) AS minute, count(*) AS orders_db,
               count(*) FILTER (WHERE p.status = 'SUCCEEDED') AS paid_db
          FROM orders.orders o LEFT JOIN payments.payments p ON p.order_id = o.id
         WHERE o.created_at > now() - interval '15 minutes' AND o.created_at < date_trunc('minute', now())
         GROUP BY 1) m
  JOIN analytics.orders_window w ON w.window_start = m.minute
 ORDER BY 1;"""


def demo_exactly_once() -> None:
    print("Commandes par minute : base PostgreSQL (vérité) vs fenêtres calculées par Spark")
    print(compose("exec", "-T", "postgres", "psql", "-U", ENV["POSTGRES_USER"], "-d", ENV["POSTGRES_DB"],
                  "-c", exactly_once_sql()))


def demo_checkpoint() -> None:
    print("1) On tue brutalement le streaming Spark (kill -9)...")
    compose("kill", "-s", "SIGKILL", "spark-streaming")
    print("   Pendant la panne, les commandes continuent : elles s'accumulent dans Kafka (lag).")
    time.sleep(40)
    print("2) Redémarrage : Spark relit ses checkpoints (/checkpoints) et reprend aux bons offsets.")
    compose("start", "spark-streaming")
    time.sleep(75)
    print("3) Vérification : aucune commande perdue ni comptée deux fois")
    demo_exactly_once()


def kpis(token: str) -> dict:
    return call("GET", "/v1/dashboard/summary", token=token)[1]["kpis"]


def shop_buy(product_id: int, quantity: int, name: str) -> dict:
    session = f"web-demo-{uuid.uuid4().hex[:12]}"
    call("POST", "/v1/shop/events", {"session_id": session, "type": "add_to_cart", "product_id": product_id})
    status, data, ms = call("POST", "/v1/shop/checkout", headers={"Idempotency-Key": session}, body={
        "customer": {"name": name, "email": name.lower().replace(" ", ".") + "@example.com"},
        "session_id": session, "items": [{"product_id": product_id, "quantity": quantity}]})
    show(f"Boutique (sans jeton) : {quantity} x produit {product_id}", status,
         {k: data.get(k) for k in ("reference", "status", "message", "total_cents")}, ms)
    return data


def demo_boutique() -> None:
    token = admin()
    print("1) Pause du simulateur pour isoler l'effet de la boutique (Spark finit les fenêtres en cours)...")
    compose("stop", "simulator")
    try:
        time.sleep(25)
        before = kpis(token)
        print(f"   Avant : {before['orders_today']} commandes, CA {before['revenue_today_cents'] / 100:.2f} €, "
              f"{before['failed_payments_today']} paiements échoués")
        print("2) Un visiteur achète dans la boutique publique (http://localhost:8080)")
        products = call("GET", "/v1/shop/products")[1]
        cheap = next(p for p in products if p["available"] > 10 and p["price_cents"] <= 6000)
        expensive = next(p for p in products if p["available"] > 0 and p["price_cents"] > 20000)
        ok = shop_buy(cheap["product_id"], 2, "Lea Martin")
        shop_buy(expensive["product_id"], 1, "Sami Diallo")
        print("3) Spark Structured Streaming met à jour les KPI (fenêtres d'1 min, trigger 10 s)...")
        for _ in range(12):
            time.sleep(5)
            after = kpis(token)
            if after["orders_today"] >= before["orders_today"] + 2:
                break
        print(f"   Après : {after['orders_today']} commandes (+{after['orders_today'] - before['orders_today']}), "
              f"CA +{(after['revenue_today_cents'] - before['revenue_today_cents']) / 100:.2f} € "
              f"(attendu +{ok['total_cents'] / 100:.2f} €), paiements échoués "
              f"+{after['failed_payments_today'] - before['failed_payments_today']}")
        status, data, _ = call("GET", "/v1/orders?channel=boutique&limit=3", token=token)
        show("Back-office : dernières commandes du canal boutique", status,
             [(o["reference"], o["status"], o["total_cents"]) for o in data["items"]])
        status, data, _ = call("GET", "/v1/alerts?limit=5", token=token)
        items = data["items"] if isinstance(data, dict) else data
        show("Alertes en direct (paiement refusé > 200 €, stock)", status, [a["message"] for a in items[:3]])
    finally:
        print("4) Reprise du simulateur.")
        compose("start", "simulator")


DEMOS = {"auth": demo_auth, "idempotence": demo_idempotence, "saga": demo_saga, "breaker": demo_breaker,
         "saturation": demo_saturation, "graphql": demo_graphql, "checkpoint": demo_checkpoint,
         "exactly-once": demo_exactly_once, "boutique": demo_boutique}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in DEMOS:
        print(__doc__)
        sys.exit(1)
    DEMOS[sys.argv[1]]()
