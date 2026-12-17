# Catalogue de données du lac (bucket `lake` sur RustFS)

Le catalogue **vivant** est régénéré à chaque batch dans `s3://lake/_catalog/catalog.json`
(métadonnées statiques de `spark/jobs/catalog.yml` + statistiques Delta : lignes, version, date, colonnes).
Lecture rapide :

```bash
docker compose exec spark-batch python3 -c "from jobs.common import s3_client; print(s3_client().get_object(Bucket='lake', Key='_catalog/catalog.json')['Body'].read().decode())"
```

ou via la console RustFS (http://localhost:9001) → bucket `lake` → `_catalog/`.

| Jeu de données | Zone | Source | Responsable | Données personnelles | Description |
|---|---|---|---|---|---|
| landing/postgres/* , landing/mongo/catalog | raw | extraction batch (`jobs/extract.py`) | Squad Data | email en clair (zone d'accès restreint) | fichiers JSON lines tels quels, par jour et par batch |
| bronze.customers | staging | PostgreSQL orders.customers | Squad Commandes | **email → customer_code (SHA-256 salé), nom supprimé** | clients historisés |
| bronze.orders / order_items / payments | staging | PostgreSQL (incrémental) | Squad Commandes / Paiement | aucune | versions successives |
| bronze.stock / warehouses | staging | PostgreSQL inventory | Squad Logistique | aucune | photos du stock |
| bronze.products | staging | MongoDB catalog | Équipe Catalogue | aucune | `attributes` en JSON texte |
| bronze.events | staging | Kafka via Spark Streaming | Squad Data | aucune | flux brut, partitionné par topic et jour |
| silver.* (customers, orders, order_items, payments, products, stock, warehouses) | curated | bronze | Squad Data | aucune | dernière version par clé, contrôlée |
| silver.order_events / inventory_events / click_events | curated | bronze.events | Squad Data | aucune | dédoublonné sur event_id |
| silver._quarantine/<table> | curated (rejets) | bronze | Squad Data | — | lignes en erreur + `_dq_errors` (règles violées) |
| gold.daily_sales | consumption | silver orders + items + products | Squad Data | aucune | ventes / jour / produit (BI) |
| gold.channel_sales | consumption | silver orders | Squad Data | aucune | commandes et CA / jour / canal de vente (boutique en ligne vs simulateur) |
| gold.product_sales | consumption | silver orders + items | Squad Data | aucune | ventes 7 j et rang — **lu par catalog-api** |
| gold.warehouse_fill | consumption | silver stock + warehouses + inventory_events | Squad Data | aucune | remplissage, statut, pic du jour |
| gold.customer_kpis | consumption | silver customers + orders | Squad Data | code pseudonymisé seulement | indicateurs marketing |

## Règles qualité (`spark/jobs/quality.py`)

| Table | Règles |
|---|---|
| orders | id non nul, client non nul, total ≥ 0, statut connu, unicité de l'id (dernière version) |
| order_items | produit non nul, quantité 1..100, prix ≥ 0 |
| payments | montant > 0, statut connu |
| products | nom non vide, prix ≥ 0, prix < 10 000 € |
| stock / warehouses | quantité ≥ 0, entrepôt non nul / capacité > 0 |
| événements | event_id unique, horodatage non nul, session non nulle, produit valide |

Le rapport de chaque exécution est écrit dans `_reports/quality/batch=<id>.json` (et `latest.json`) :
nombre de lignes contrôlées et en échec par règle, doublons retirés, statut OK / KO / DEDUP.
