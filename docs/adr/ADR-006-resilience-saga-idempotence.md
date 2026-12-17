# ADR-006 — Résilience (timeout, retry, circuit breaker, bulkhead), saga et idempotence

**Statut :** acceptée · **Volet :** 3

## Contexte
Une commande touche 3 services. Une panne du paiement ne doit ni bloquer toute la plateforme, ni laisser du stock réservé pour rien, ni encaisser deux fois.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **Saga orchestrée par orders-api** | logique lisible à un endroit, testable | orders-api devient le coordinateur |
| Saga chorégraphiée (événements Kafka) | découplage fort | difficile à suivre et à déboguer |
| Transaction distribuée (2PC) | cohérence immédiate | bloquante, non supportée entre API HTTP |

## Décision
- **Saga orchestrée** (`orders_svc/saga.py`) : prix → réservation → paiement ; si le paiement échoue ou est indisponible, **compensation** `POST /v1/stock/release`.
- **Idempotence** partout : `Idempotency-Key` sur `POST /v1/orders` (table dédiée), réservation unique par `(order_id, product_id)`, paiement unique par clé `order-{id}`. Les retries deviennent sûrs.
- Client HTTP résilient (`market_common/resilience.py`) : **timeout** 2 s, **retry** 3 essais avec backoff exponentiel + jitter (5xx/réseau seulement), **circuit breaker** (5 échecs → ouvert 15 s → semi-ouvert), **bulkhead** (20 appels simultanés max par dépendance).
- Un refus métier (paiement > 200 €) renvoie `201 status=FAILED` : ce n'est pas une panne, il n'ouvre pas le circuit.

## Conséquences
- (+) Démonstration : avec le paiement en panne, les appels passent de ~800 ms à ~30 ms une fois le circuit ouvert, le stock est rendu.
- (−) Si la compensation elle-même échoue (stock indisponible), la réservation reste : métrique `saga_compensations_total{result="failed"}` + log `compensation_failed` ; plan B : job de réconciliation (réservations RESERVED de commandes PAYMENT_FAILED).
- (−) Publication Kafka après COMMIT sans outbox : un crash entre les deux perd l'événement ; plan B : pattern transactional outbox.
