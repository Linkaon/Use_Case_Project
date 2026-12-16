import asyncio

import httpx
import pytest
from market_common.resilience import (
    Bulkhead,
    BulkheadFullError,
    CircuitBreaker,
    CircuitOpenError,
    ResilientClient,
    UpstreamError,
    retry_async,
)


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


async def boom():
    raise UpstreamError("panne")


async def ok():
    return "ok"


async def test_circuit_s_ouvre_apres_n_echecs_puis_se_referme():
    clock = Clock()
    breaker = CircuitBreaker("test", failure_threshold=3, recovery_timeout=10, clock=clock)
    for _ in range(3):
        with pytest.raises(UpstreamError):
            await breaker.call(boom)
    assert breaker.state == "open"
    with pytest.raises(CircuitOpenError):  # on n'appelle même plus le service
        await breaker.call(ok)
    clock.now = 11  # après le délai : semi-ouvert, un appel test passe
    assert await breaker.call(ok) == "ok"
    assert breaker.state == "closed"


async def test_echec_en_semi_ouvert_rouvre_le_circuit():
    clock = Clock()
    breaker = CircuitBreaker("test2", failure_threshold=1, recovery_timeout=5, clock=clock)
    with pytest.raises(UpstreamError):
        await breaker.call(boom)
    clock.now = 6
    with pytest.raises(UpstreamError):
        await breaker.call(boom)
    assert breaker.state == "open"


async def test_retry_reussit_apres_erreurs_transitoires():
    attempts = {"n": 0}

    async def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise UpstreamError("transitoire")
        return "ok"

    assert await retry_async(flaky, "t", attempts=3, base_delay=0.001) == "ok"
    assert attempts["n"] == 3


async def test_bulkhead_refuse_au_dela_de_la_limite():
    bulkhead = Bulkhead("test", max_concurrent=1, max_wait=0.05)
    gate = asyncio.Event()

    async def slow():
        await gate.wait()

    task = asyncio.create_task(bulkhead.run(slow))
    await asyncio.sleep(0.01)
    with pytest.raises(BulkheadFullError):
        await bulkhead.run(ok)
    gate.set()
    await task


async def test_client_resilient_5xx_retry_puis_circuit_ouvert():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(503)

    client = ResilientClient("payments-test", "http://payments", attempts=2, failure_threshold=2)
    client.client = httpx.AsyncClient(base_url="http://payments", transport=httpx.MockTransport(handler))
    for _ in range(2):
        with pytest.raises(UpstreamError):
            await client.request("POST", "/v1/payments")
    assert calls["n"] == 4  # 2 appels x 2 tentatives
    with pytest.raises(CircuitOpenError):
        await client.request("POST", "/v1/payments")
    assert calls["n"] == 4  # circuit ouvert : aucun appel réseau


async def test_client_resilient_4xx_n_est_pas_une_panne():
    client = ResilientClient("inv-test", "http://inv", failure_threshold=1)
    client.client = httpx.AsyncClient(base_url="http://inv", transport=httpx.MockTransport(lambda r: httpx.Response(409)))
    for _ in range(3):
        assert (await client.request("POST", "/v1/stock/reserve")).status_code == 409
    assert client.breaker.state == "closed"
