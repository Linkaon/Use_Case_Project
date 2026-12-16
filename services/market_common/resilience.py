"""Patterns de résilience : timeout, retry, circuit breaker, bulkhead.

Ordre d'application d'un appel sortant :
    bulkhead  ->  circuit breaker  ->  retry (backoff)  ->  timeout HTTP
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any, Awaitable, Callable

import httpx
from prometheus_client import Counter, Gauge

log = logging.getLogger("market.resilience")

BREAKER_STATE = Gauge("circuit_breaker_state", "État du circuit (0=fermé,1=ouvert,2=semi-ouvert)", ["name"])
BREAKER_TRANSITIONS = Counter("circuit_breaker_transitions_total", "Changements d'état du circuit", ["name", "state"])
BULKHEAD_REJECTED = Counter("bulkhead_rejected_total", "Appels refusés par le bulkhead", ["name"])
RETRIES = Counter("http_client_retries_total", "Nouvelles tentatives d'appel", ["name"])

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"
_STATE_VALUE = {CLOSED: 0, OPEN: 1, HALF_OPEN: 2}


class CircuitOpenError(Exception):
    """Le circuit est ouvert : on n'appelle pas le service en panne."""


class BulkheadFullError(Exception):
    """Trop d'appels simultanés vers cette dépendance."""


class UpstreamError(Exception):
    """Erreur technique (5xx, timeout, réseau) d'une dépendance."""


class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 5, recovery_timeout: float = 15.0,
                 clock: Callable[[], float] = time.monotonic):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.clock = clock
        self.failures = 0
        self.opened_at = 0.0
        self.state = CLOSED
        BREAKER_STATE.labels(name).set(0)

    def _set(self, state: str) -> None:
        if state != self.state:
            log.warning("circuit_breaker", extra={"event": "circuit_breaker", "breaker": self.name,
                                                   "from": self.state, "to": state})
            self.state = state
            BREAKER_STATE.labels(self.name).set(_STATE_VALUE[state])
            BREAKER_TRANSITIONS.labels(self.name, state).inc()

    def allow(self) -> bool:
        if self.state == OPEN and self.clock() - self.opened_at >= self.recovery_timeout:
            self._set(HALF_OPEN)  # on laisse passer un appel test
        return self.state != OPEN

    def on_success(self) -> None:
        self.failures = 0
        self._set(CLOSED)

    def on_failure(self) -> None:
        self.failures += 1
        if self.state == HALF_OPEN or self.failures >= self.failure_threshold:
            self.opened_at = self.clock()
            self._set(OPEN)

    async def call(self, fn: Callable[[], Awaitable[Any]]) -> Any:
        if not self.allow():
            raise CircuitOpenError(f"Circuit {self.name} ouvert")
        try:
            result = await fn()
        except Exception:
            self.on_failure()
            raise
        self.on_success()
        return result


class Bulkhead:
    """Limite le nombre d'appels simultanés vers une dépendance : une panne ne bloque pas tout."""

    def __init__(self, name: str, max_concurrent: int = 10, max_wait: float = 0.5):
        self.name = name
        self.sem = asyncio.Semaphore(max_concurrent)
        self.max_wait = max_wait

    async def run(self, fn: Callable[[], Awaitable[Any]]) -> Any:
        try:
            await asyncio.wait_for(self.sem.acquire(), timeout=self.max_wait)
        except asyncio.TimeoutError as exc:
            BULKHEAD_REJECTED.labels(self.name).inc()
            raise BulkheadFullError(f"Bulkhead {self.name} plein") from exc
        try:
            return await fn()
        finally:
            self.sem.release()


async def retry_async(fn: Callable[[], Awaitable[Any]], name: str, attempts: int = 3,
                      base_delay: float = 0.2, retry_on: tuple = (UpstreamError,)) -> Any:
    """Réessaie avec backoff exponentiel + jitter. À n'utiliser que sur des appels idempotents."""
    for attempt in range(1, attempts + 1):
        try:
            return await fn()
        except retry_on:
            if attempt == attempts:
                raise
            RETRIES.labels(name).inc()
            await asyncio.sleep(base_delay * (2 ** (attempt - 1)) + random.uniform(0, base_delay))


class ResilientClient:
    """Client HTTP vers UNE dépendance, avec timeout + retry + circuit breaker + bulkhead."""

    def __init__(self, name: str, base_url: str, timeout: float = 2.0, attempts: int = 3,
                 failure_threshold: int = 5, recovery_timeout: float = 15.0, max_concurrent: int = 20,
                 headers: dict | None = None):
        self.name = name
        self.attempts = attempts
        self.client = httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(timeout), headers=headers or {})
        self.breaker = CircuitBreaker(name, failure_threshold, recovery_timeout)
        self.bulkhead = Bulkhead(name, max_concurrent)

    async def _once(self, method: str, url: str, **kwargs) -> httpx.Response:
        try:
            response = await self.client.request(method, url, **kwargs)
        except httpx.TransportError as exc:  # timeout, connexion refusée...
            raise UpstreamError(f"{self.name}: {exc.__class__.__name__}") from exc
        if response.status_code >= 500:
            raise UpstreamError(f"{self.name}: HTTP {response.status_code}")
        return response  # les 4xx sont des réponses métier, pas des pannes

    async def request(self, method: str, url: str, **kwargs) -> httpx.Response:
        async def with_retry():
            return await retry_async(lambda: self._once(method, url, **kwargs), self.name, self.attempts)

        return await self.bulkhead.run(lambda: self.breaker.call(with_retry))

    async def aclose(self) -> None:
        await self.client.aclose()
