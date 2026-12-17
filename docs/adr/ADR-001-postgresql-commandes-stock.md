# ADR-001 — PostgreSQL pour les commandes, le stock, les paiements et l'authentification

**Statut :** acceptée · **Volet :** 1 (stockage)

## Contexte
Commandes, stock et paiements sont des données où l'exactitude prime : ne jamais vendre un produit
absent du stock, ne jamais encaisser deux fois. Volume : quelques millions d'événements/jour, mais
quelques dizaines de milliers de commandes/jour seulement. Besoin de transactions multi-lignes
(commande + lignes), de contraintes (quantités ≥ 0, montants ≥ 0) et de requêtes relationnelles.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **PostgreSQL** | ACID, FK, CHECK, partitionnement natif, index partiels, outillage de sauvegarde (pg_dump/PITR) | scalabilité en écriture verticale d'abord |
| MongoDB | schéma souple, scalabilité horizontale | transactions multi-documents plus lourdes, pas de FK |
| Cassandra | écritures massives, haute disponibilité | cohérence à terme (BASE), pas de transaction ni de jointure |

## Décision
PostgreSQL 16, **un seul serveur, un schéma et un rôle par service** (`orders_svc`, `inventory_svc`,
`payments_svc`, `auth_svc`, `analytics_svc`, + `lake_reader` en lecture seule pour l'extraction).
Au sens CAP, on privilégie la **cohérence** (CP) : en cas de panne, mieux vaut refuser une commande
que vendre un stock inexistant.

- `orders.orders` est **partitionnée par mois** (`created_at`) ; fonction `ensure_month_partition()` + partition par défaut.
- Index : `customer_id`, `(status, created_at)`, `created_at`, `order_items(order_id|product_id)`, index partiel `stock(quantity) WHERE quantity <= 20`.
- Contraintes : `CHECK quantity >= 0`, `total_cents >= 0`, statuts énumérés, `UNIQUE (order_id, product_id)`.
- Idempotence en base : `orders.idempotency_keys`, `payments.idempotency_key UNIQUE`, `reservations PK (order_id, product_id)`.

## Conséquences
- (+) Transactions ACID : la commande s'enregistre en entier ou pas du tout. EXPLAIN : 27 ms → 1 ms avec index (voir `docs/resultats.md`).
- (+) Isolation forte entre services sans multiplier les serveurs (coût).
- (−) Plus de FK entre schémas : `product_id` et `order_id` sont vérifiés par le code via les API.
- (−) Un seul serveur = point unique de panne → plan B : réplique en lecture (streaming replication), puis séparation des bases par service si la charge l'exige.
- Sauvegarde : `scripts/backup.sh` (pg_dump -Fc) + test de restauration `scripts/restore-test.sh` ; en production, WAL archiving pour le PITR.
