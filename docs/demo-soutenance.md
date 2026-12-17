# Déroulé de la démonstration (20–30 min)

Avant le passage : `docker compose up -d` au moins 10 minutes avant (le simulateur produit de l'historique),
puis `make batch` pour une exécution batch fraîche. Ouvrir : écran :8080 (admin), Grafana :3000, Jaeger :16686, console RustFS :9001.

| # | Ce que je montre | Commande / écran | Ce que le jury doit voir |
|---|---|---|---|
| 1 | Architecture | `docs/architecture.md` | 5 couches, schéma de l'équipe, RustFS à la place de MinIO |
| 1 bis | Boutique publique | http://localhost:8080 (simulateur en pause : `docker compose stop simulator`) | achat sans compte, puis bouton « Connexion » → back-office |
| 2 | Vue d'ensemble | onglet 1 | KPI du jour (Spark → analytics), commandes/heure, ruptures, alertes en direct |
| 3 | Sécurité | `python scripts/demo.py auth` | 401 sans jeton, 401 jeton expiré, 403 analyst sur POST, 201 admin |
| 3 bis | Impact de la boutique | `python scripts/demo.py boutique` + onglets 1, 2 et 4 | KPI qui augmentent du montant exact, canal « boutique », alertes stock / paiement en ~10 s |
| 4 | Commandes + saga | `python scripts/demo.py saga` puis onglet 2 | PAYMENT_FAILED > 200 €, stock identique avant/après |
| 5 | Idempotence | `python scripts/demo.py idempotence` | même id de commande pour 2 envois |
| 6 | Circuit breaker | `python scripts/demo.py breaker` + Grafana « Circuit breakers » + Prometheus /alerts | latence 800 ms → 30 ms, alerte CircuitBreakerOpen |
| 7 | Catalogue GraphQL | onglet 3 (créer un produit) + `python scripts/demo.py graphql` | attributs variables, FORBIDDEN pour analyst, ligne de stock créée |
| 8 | Logistique / temps réel | `python scripts/demo.py saturation` + onglet 4 | entrepôt > 90 %, alerte en direct en ~20 s |
| 9 | Panne volontaire du streaming | `python scripts/demo.py checkpoint` + Grafana « Lag » | lag qui monte puis redescend, écart de comptage = 0 |
| 10 | Pic de commandes | `make spike` + Grafana « Messages Kafka / s » | alerte order_spike, lag absorbé |
| 11 | Lakehouse | console RustFS (zones), `make time-travel` | landing/bronze/silver/gold, historique Delta, retour à la v0 |
| 12 | Qualité + catalogue | `_reports/quality/latest.json`, `_catalog/catalog.json` | doublons retirés, quarantaine, propriétaires, dates |
| 13 | Stockage | `make explain`, `make backup && make restore` | 27 ms → 1 ms, partition pruning, restauration vérifiée |
| 14 | Observabilité | onglet 5 + Jaeger (trace d'une commande) | p95, erreurs, débit, statut par service ; trace orders → catalog → inventory → payments |
| 15 | CI | onglet Actions GitHub | lint, unitaires, Spark, e2e au vert |

## Questions probables du jury (et réponses)

- *Pourquoi pas de FK entre services ?* Chaque service possède ses données (ADR-001/005) ; le lien est vérifié par le code via les API (orders refuse un produit inconnu, catalog crée la ligne de stock et annule si échec).
- *Exactly-once vraiment ?* Offsets dans le checkpoint + puits idempotents (UPSERT par fenêtre, id d'alerte déterministe, Delta transactionnel) + `collect_set(order_id)`. Prouvé par la comparaison base/Spark après `kill -9` (ADR-007).
- *Et si la compensation échoue ?* Log `compensation_failed` + métrique ; job de réconciliation à prévoir (ADR-006).
- *Pourquoi Spark et pas Flink ?* Un seul moteur batch + streaming, latence ~10 s suffisante pour logistique/BI ; Flink pour l'antifraude < 2 s (ADR-007).
- *Pourquoi streaming pour l'analyst ?* Ce n'est pas indispensable (adéquation moyenne) : micro-batch 10 s mutualisé avec la logistique ; un batch toutes les minutes suffirait.
- *Pourquoi RustFS ?* Compatibilité S3 complète, licence Apache 2.0, pérennité ; le code ne connaît que S3 (ADR-003).
