"""Règles métier du paiement (pures, testées unitairement)."""
from __future__ import annotations

PAYMENT_LIMIT_CENTS = 20_000  # 200 €


def decide(amount_cents: int) -> tuple[str, str | None]:
    if amount_cents > PAYMENT_LIMIT_CENTS:
        return "FAILED", "AMOUNT_LIMIT_EXCEEDED"
    return "SUCCEEDED", None
