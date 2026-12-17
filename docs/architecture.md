# Architecture de la plateforme Market

## Vue d'ensemble (5 couches)

| Couche | Composants |
|---|---|
| Sources | boutique en ligne publique (vrais visiteurs), site simulé (clics, commandes), services métier (événements commandes, stock, catalogue) |
| Ingestion / streaming | Apache Kafka (KRaft) — topics par domaine ; Spark Structured Streaming |
| Stockage | OLTP : PostgreSQL (4 schémas + analytics), MongoDB (catalogue) · Lakehouse : Delta Lake sur **RustFS** (S3) |
| Services / API | NGINX (gateway), 6 microservices FastAPI (REST + GraphQL), résilience, observabilité |
| Consommateurs | back-office 5 onglets, Grafana, équipes BI (zone gold) |

```mermaid
flowchart LR
  subgraph Sources
    SHOPUI[Boutique en ligne<br/>visiteurs sans compte]
    SIM[Simulateur site]
  end
  subgraph Gateway
    GW[NGINX :8080<br/>JWT auth_request<br/>rate limit]
  end
  subgraph Services
    AUTH[auth-api]
    ORD[orders-api]
    CAT[catalog-api GraphQL]
    INV[inventory-api]
    PAY[payments-api]
    DASH[dashboard-api]
    SHOP[shop-api<br/>compte shop-svc]
  end
  subgraph Stockage
    PG[(PostgreSQL<br/>orders · inventory · payments · auth · analytics)]
    MG[(MongoDB catalog)]
  end
  subgraph Streaming
    K{{Kafka}}
    SS[Spark Structured Streaming]
  end
  subgraph Lake[Data Lake — RustFS S3 / Delta Lake]
    L[Landing / raw] --> B[Bronze / staging] --> S[Silver / curated] --> G[Gold / consumption]
  end
  SHOPUI -- /v1/shop/* public, débit limité --> GW
  GW --> SHOP
  SHOP -- produits --> CAT
  SHOP -- client + commande --> ORD
  SHOP -- navigation --> K
  SIM -- clics --> K
  SIM -- commandes --> GW
  UI[Écran back-office] --> GW
  GW --> AUTH & ORD & CAT & INV & PAY & DASH
  ORD -- 1. prix --> CAT
  ORD -- 2. réserve --> INV
  ORD -- 3. paiement --> PAY
  CAT -- POST /stock --> INV
  ORD & INV & CAT -- événements --> K
  K --> SS
  SS -- KPI, alertes --> PG
  SS -- flux brut --> B
  SS -- alertes --> K
  K -- topic alerts --> DASH -- SSE --> UI
  UI -- page_view --> DASH -- clickstream --> K
  PG & MG -- extract batch --> L
  G -- ventes 7 j (delta-rs) --> CAT
  AUTH & ORD & INV & PAY --> PG
  CAT --> MG
```

**Boutique en ligne.** La page d'accueil (`/`) est une boutique publique ; le bouton « Connexion » mène au
back-office (`/admin/`). shop-api ne possède aucune donnée : il lit le catalogue, crée le client (par email)
et la commande via orders-api avec son compte technique `shop-svc`. La commande suit donc **la même saga**
(prix → réservation → paiement) et publie les mêmes événements Kafka que le reste : KPI, alertes, stock,
remplissage des entrepôts, data lake et graphiques sont mis à jour sans code spécifique. La colonne
`orders.channel` (boutique / simulateur / back-office / historique), déduite du compte appelant, permet de
distinguer les ventes de la boutique (filtre de l'onglet Commandes, table `gold.channel_sales`). Voir ADR-009.

Correspondance avec le schéma de l'équipe : `Kafka ↔ Dashboard` (l'écran publie ses clics dans Kafka
et reçoit les alertes du topic `alerts`), `Kafka → Spark → Bronze`, `Spark → Dashboard` (tables
analytics), `RustFS → Landing`, `Landing → Bronze → Silver → Gold`, `Gold → Catalog`,
`Dashboard → API Gateway ↔ Auth`, `Gateway → Order → Catalog / Inventory / Payments`, `Catalog → Inventory`.

## Zones du data lake (bucket `lake` sur RustFS)

| Zone (médaillon) | Zone (cahier des charges) | Contenu | Format | Quand une donnée y entre |
|---|---|---|---|---|
| `landing/` | raw | extractions PostgreSQL / MongoDB telles quelles | JSON lines | à chaque batch (complet pour les référentiels, **incrémental** pour commandes, lignes, paiements) |
| `bronze/` | staging | données typées, horodatées (`_batch_id`, `_ingested_at`), **email remplacé par `customer_code`** ; flux Kafka brut (`bronze/events`) | Delta (append) | batch : juste après landing · streaming : toutes les 30 s |
| `silver/` | curated | dernière version par clé, contrôles qualité, lignes en erreur dans `silver/_quarantine/` | Delta (MERGE) | quand la donnée bronze passe tous les contrôles |
| `gold/` | consumption | agrégats métier : `daily_sales`, `product_sales` (lu par catalog-api), `warehouse_fill`, `customer_kpis` | Delta (overwrite versionné) | recalcul à chaque batch |
| `_catalog/`, `_reports/`, `_state/` | — | catalogue de données, rapports qualité, état des extractions incrémentales | JSON | à chaque batch |

## Flux temps réel (Spark Structured Streaming)

| Requête | Entrée | Traitement | Sortie |
|---|---|---|---|
| bronze_events | tous les topics | copie brute | Delta `bronze/events` (exactly-once natif) |
| orders_kpi | orders-events | fenêtre 1 min, watermark 2 min, `collect_set(order_id)` (dédoublonnage dans l'état) | `analytics.orders_window` (UPSERT) + alerte pic |
| payment_alerts | orders-events | filtre `payment_failed` | `analytics.alerts` + topic `alerts` |
| abandoned_carts | clickstream-events | **fenêtre de session** (2 min en démo, 30 min en prod), watermark 1 min | alerte panier abandonné |
| stock_alerts | inventory-events | quantité ≤ seuil | alerte rupture proche / rupture |
| warehouse_fill | inventory-events | fenêtre glissante 1 min / 30 s, `max_by(units, event_time)` | `analytics.warehouse_fill` + alerte > 90 % |

Topics : `clickstream-events` (6 partitions, clé session), `orders-events` (3, clé commande),
`inventory-events` (3, **clé warehouse_id**), `catalog-events` (1), `alerts` (1).

## Saga de commande

```mermaid
sequenceDiagram
  participant C as Client (gateway)
  participant O as orders-api
  participant CA as catalog-api
  participant I as inventory-api
  participant P as payments-api
  C->>O: POST /v1/orders (Idempotency-Key)
  O->>CA: productsByIds (prix, statut)
  O->>O: TRANSACTION commande + lignes + clé (PENDING)
  O->>I: POST /v1/stock/reserve (idempotent par order_id)
  alt stock insuffisant
    O->>O: CANCELLED / OUT_OF_STOCK
  else réservé
    O->>P: POST /v1/payments (Idempotency-Key = order-{id})
    alt paiement OK
      O->>O: PAID
    else refus ou panne (circuit ouvert)
      O->>I: POST /v1/stock/release (compensation)
      O->>O: PAYMENT_FAILED
    end
  end
  O-->>C: 201 commande (statut final)
```

## Observabilité

- **Métriques** : chaque service expose `/metrics` (requêtes, latence en histogramme, état des circuits,
  issues de saga) ; Spark exporte lag, débit, durée des micro-batches, événements en retard (port 9108) ;
  kafka-exporter et nginx-exporter complètent. Prometheus collecte toutes les 5 s.
- **Tableau de bord** Grafana provisionné (`infra/grafana/dashboards/market.json`), dont 2 indicateurs par rôle.
- **Alertes** Prometheus (`infra/prometheus/alerts.yml`) : service arrêté, erreurs > 5 %, p95 > 1 s,
  circuit ouvert, lag > 1 000, streaming bloqué, p99 paiement > 2 s. Elles apparaissent aussi dans l'onglet Observabilité.
- **Traces** OpenTelemetry (FastAPI + httpx) vers Jaeger : une commande montre orders → catalog → inventory → payments.
- **Logs** JSON sur stdout, avec `trace_id` pour relier un log à sa trace ; refus 401/403 journalisés (`event=access_denied`).
