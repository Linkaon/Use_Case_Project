# Résultats mesurés (prototype, machine 4 cœurs / 16 Go)

Mesures obtenues en lançant la plateforme avec `docker compose up` et les scripts de `scripts/`.

## Index (EXPLAIN ANALYZE) — `make explain`

Requête « 20 dernières commandes d'un client », table `orders` partitionnée (~202 000 lignes) :

| | Plan | Temps d'exécution |
|---|---|---|
| Sans index `customer_id` | Seq Scan sur chaque partition | **27,0 ms** |
| Avec index `customer_id` | Bitmap Index Scan sur `orders_2026_xx_customer_id_idx` | **0,98 ms** (÷ 27) |

Partitionnement : `WHERE created_at >= '2026-03-01' AND created_at < '2026-04-01'` → le plan ne lit que
`orders_2026_03` (partition pruning).

## Sauvegarde / restauration — `make backup && make restore`

pg_dump (4,5 Mo) + mongodump restaurés dans des bases neuves `market_restore` : toutes les tables
(customers, order_items, stock, warehouses, payments, users) et les 21 produits retrouvés — « Restauration vérifiée ».

## Exactly-once et reprise après panne — `python scripts/demo.py checkpoint`

Le conteneur `spark-streaming` est tué (`kill -9`) pendant 40 s alors que les commandes continuent, puis redémarré.
Comparaison minute par minute entre PostgreSQL (vérité) et les fenêtres Spark :

| minute | commandes en base | commandes Spark | payées en base | payées Spark | résultat |
|---|---|---|---|---|---|
| 21:41 (redémarrage) | 39 | 39 | 35 | 35 | OK |
| 21:46 | 55 | 55 | 32 | 32 | OK |
| 21:47 (kill -9) | 49 | 49 | 43 | 43 | OK |
| 21:48 (panne) | 47 | 47 | 47 | 47 | OK |
| 21:49 (reprise) | 43 | 43 | 40 | 40 | OK |

**Écart de comptage = 0** sur les 12 minutes observées ; reprise en moins de 30 s après redémarrage.
Les doublons volontaires du simulateur (2 % des clics) sont retirés : `click_events.unique_event_id` = 50 doublons sur 2 993.

## Circuit breaker — `python scripts/demo.py breaker`

Paiement en panne (100 % d'erreurs 503) :

| commandes | temps de réponse | explication |
|---|---|---|
| 1 à 4 | 700–840 ms | 3 tentatives avec backoff, puis échec compté |
| 5 à 8 | 25–30 ms | circuit **ouvert** : aucun appel au service en panne |

Chaque commande finit en `PAYMENT_FAILED / PAYMENT_SERVICE_UNAVAILABLE` et le stock réservé est rendu.

## Sécurité — `python scripts/demo.py auth`

| Appel | Résultat |
|---|---|
| GET /v1/orders sans jeton | 401 |
| GET /v1/orders avec jeton expiré | 401 |
| GET /v1/orders en analyst | 200 |
| POST /v1/orders en analyst | 403 |
| POST /v1/orders en admin | 201 |
| GET /v1/warehouses en catalog_manager | 403 |
| 40 logins en rafale | 429 (rate limit gateway) |

## Observabilité (onglet 5, trafic du simulateur ~1 commande/s)

| Service | p95 | erreurs |
|---|---|---|
| auth-api | 5–7 ms | 0 % |
| orders-api (saga complète) | 80 ms | 0 % |
| inventory-api | 20 ms | 0 % |
| payments-api | 10–18 ms | 0 % |
| pipeline Kafka/Spark | lag 0 message, ~20 messages/s | — |

Fraîcheur des KPI à l'écran : 1 à 15 s (trigger Spark de 10 s).

## Tests automatisés

`pytest` : 38 tests (unitaires, contrats OpenAPI/GraphQL, transformations Spark, parcours complet) — tous au vert.

## Boutique en ligne : impact mesuré sur le back-office

Mesure avec le simulateur en pause (`python scripts/demo.py boutique`) :

| Mesure | Avant | Après | Écart attendu |
|---|---|---|---|
| Commandes du jour (Spark → analytics) | 765 | 767 | +2 (un achat payé, un refusé) |
| Chiffre d'affaires | 60 677,15 € | 60 777,13 € | +99,98 € (2 × 49,99 €) — exact |
| Paiements échoués | 44 | 45 | +1 (panier de 249,99 € > 200 €) |
| Délai achat → KPI mis à jour | — | 10 à 20 s | trigger 10 s |
| Délai achat → alerte `payment_failed` / `low_stock` | — | ~7 s | — |
| Panier abandonné d'un visiteur anonyme | — | alerte après ~3 min | écart de session 2 min + watermark 1 min |

La zone gold `channel_sales` sépare bien les canaux (exemple du 15/12 : boutique 8 commandes dont 7 payées,
simulateur 385, back-office 2, historique 43). Tests : 49 tests verts (9 nouveaux pour la boutique, dont un
parcours complet : achat sans jeton → commande visible côté back-office → stock décrémenté).

