from orders_svc.saga import FAILED, INSUFFICIENT, OK, SUCCEEDED, UNAVAILABLE, OrderDraft, run_saga


class FakeDeps:
    def __init__(self, reserve=OK, pay=(SUCCEEDED, None)):
        self._reserve, self._pay = reserve, pay
        self.calls = []

    async def reserve(self, order_id, items):
        self.calls.append("reserve")
        return self._reserve

    async def release(self, order_id):
        self.calls.append("release")
        return True

    async def pay(self, order_id, amount, key):
        self.calls.append(f"pay:{key}")
        return self._pay


async def run(deps):
    statuses, events = [], []

    async def set_status(status, reason):
        statuses.append((status, reason))

    async def publish(event, payload):
        events.append(event)

    order = OrderDraft(order_id=42, total_cents=25000, items=[{"product_id": 4, "quantity": 1}], idempotency_key="k")
    result = await run_saga(order, deps, set_status, publish)
    return result, statuses, events


async def test_saga_nominale():
    deps = FakeDeps()
    result, _, events = await run(deps)
    assert result == ("PAID", None)
    assert deps.calls == ["reserve", "pay:order-42"]  # clé d'idempotence stable pour le paiement
    assert events == ["order_paid"]


async def test_paiement_refuse_rend_le_stock():
    deps = FakeDeps(pay=(FAILED, "AMOUNT_LIMIT_EXCEEDED"))
    result, _, events = await run(deps)
    assert result == ("PAYMENT_FAILED", "AMOUNT_LIMIT_EXCEEDED")
    assert deps.calls == ["reserve", "pay:order-42", "release"]  # compensation
    assert events == ["payment_failed"]


async def test_paiement_indisponible_rend_le_stock():
    deps = FakeDeps(pay=(UNAVAILABLE, None))
    result, _, _ = await run(deps)
    assert result == ("PAYMENT_FAILED", "PAYMENT_SERVICE_UNAVAILABLE")
    assert deps.calls[-1] == "release"


async def test_stock_insuffisant_annule_sans_paiement():
    deps = FakeDeps(reserve=INSUFFICIENT)
    result, _, _ = await run(deps)
    assert result == ("CANCELLED", "OUT_OF_STOCK")
    assert not any(c.startswith("pay") for c in deps.calls)
