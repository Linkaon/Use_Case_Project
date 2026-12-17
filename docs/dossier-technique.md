# Dossier technique — Plateforme data Market

*Mastère Spécialisé Data & Generative AI Engineering — Projet final Bloc 1*

---

## 1. Contexte et objectifs

Market est un acteur fictif du retail e-commerce multi-domaines (catalogue, commandes, paiement,
logistique). Sa plateforme historique repose sur des bases relationnelles cloisonnées et un reporting
batch à J+1 : aucune vision temps réel. La direction data demande une plateforme capable :

1. d'unifier le stockage transactionnel (OLTP) et analytique (lakehouse) ;
2. d'exposer données et fonctionnalités via des API documentées et sécurisées ;
3. de détecter en quasi temps réel les événements critiques (rupture, échec de paiement, panier abandonné, saturation d'entrepôt, pic de commandes) ;
4. d'absorber les pics de charge sans dégradation.

Le prototype livré couvre les **quatre volets**, une **boutique en ligne publique** et un back-office à **cinq onglets** dont chaque chiffre
provient des bases, des API ou du flux Kafka. Il démarre en une commande (`docker compose up -d --build`).

**Choix structurant de l'équipe :** le stockage objet du data lake est **RustFS**, un serveur compatible
S3 écrit en Rust, à la place de MinIO (ADR-003).

## 2. Architecture cible

### 2.1 Cinq couches

| Couche | Rôle | Technologies |
|---|---|---|
| Sources | clics, recherches, commandes, mouvements de stock | simulateur, microservices |
| Ingestion & streaming | transport et traitement continu | Kafka 3.8 (KRaft), Spark Structured Streaming 3.5 |
| Stockage | OLTP + lakehouse | PostgreSQL 16, MongoDB 7, Delta Lake 3.2 sur RustFS |
| Services & API | exposition sécurisée et résiliente | NGINX, FastAPI (REST), Ariadne (GraphQL), Prometheus, Grafana, OpenTelemetry/Jaeger |
| Consommateurs | décisions | back-office, Grafana, BI (zone gold) |

### 2.2 Flux principaux

Le schéma de l'équipe (Kafka ↔ Dashboard, Kafka → Spark → Bronze, RustFS → Landing → Bronze → Silver →
Gold → Catalog, Dashboard → Gateway ↔ Auth, Gateway → Order → Catalog/Inventory/Payments, Catalog → Inventory)
est implémenté tel quel (voir `docs/architecture.md`, diagrammes Mermaid) :

- **Flux transactionnel** : écran ou simulateur → gateway (JWT, rate limit) → orders-api qui orchestre
  catalog-api (prix), inventory-api (réservation) et payments-api (encaissement).
- **Flux événementiel** : orders-api, inventory-api et catalog-api publient leurs événements dans Kafka après
  COMMIT ; le site (simulateur) publie les clics ; l'écran publie ses navigations (`POST /v1/events`).
- **Flux temps réel** : Spark lit Kafka, écrit le brut en zone bronze, calcule KPI et alertes dans le
  schéma `analytics`, publie les alertes nouvelles sur le topic `alerts` ; dashboard-api les pousse à l'écran (SSE).
- **Flux batch** : extraction PostgreSQL (rôle lecture seule) et MongoDB vers `landing`, puis Spark
  landing → bronze → silver → gold toutes les 5 minutes ; la zone gold alimente le catalogue (ventes 7 jours).

### 2.3 Découpage en services

| Service | Données (propriétaire) | Appelle | Exposé |
|---|---|---|---|
| auth-api | PostgreSQL `auth` | — | login, refresh, verify, admin |
| orders-api | PostgreSQL `orders` | catalog, inventory, payments | REST /v1/orders, /v1/customers |
| inventory-api | PostgreSQL `inventory` | — | REST /v1/stock, /v1/inventory, /v1/warehouses |
| payments-api | PostgreSQL `payments` | — | REST /v1/payments |
| catalog-api | MongoDB `catalog` (+ lecture gold) | inventory | GraphQL /v1/graphql |
| dashboard-api | PostgreSQL `analytics` (lecture) | inventory, catalog, Prometheus, Kafka | REST /v1/dashboard, /v1/alerts (SSE), /v1/events |
| shop-api | aucune | catalog, orders, Kafka | REST public /v1/shop (produits, navigation, paiement) |

## 3. Volet 1 — Stockage des données (SQL & NoSQL)

### 3.1 Choix des moteurs (ADR-001, ADR-002)

- **PostgreSQL** pour commandes, stock, paiements et utilisateurs : exactitude indispensable (ne pas
  vendre un stock inexistant, ne pas encaisser deux fois) → ACID, contraintes, transactions. Choix CP au sens CAP.
- **MongoDB** pour le catalogue : produits hétérogènes (`attributes` : autonomie, pointure, puissance…),
  lecture majoritaire, fiche complète en un document. Disponibilité privilégiée, cohérence à terme acceptable.
- Cassandra a été écartée (cohérence à terme incompatible avec le stock), Neo4j n'avait pas de cas d'usage (recommandations hors périmètre).

### 3.2 Modèle

Un serveur PostgreSQL, **cinq schémas** (orders, inventory, payments, auth, analytics), un rôle par service
(`ALTER ROLE ... SET search_path`, `GRANT` limités au schéma, aucun droit DDL). Aucune FK entre schémas :
`product_id` et `order_id` sont des **liens applicatifs** vérifiés par le code.

| Schéma | Tables | Points clés |
|---|---|---|
| orders | customers, orders (partitionnée), order_items, idempotency_keys | PK `(id, created_at)` imposée par le partitionnement, FK composite des lignes |
| inventory | warehouses, stock, reservations | `CHECK quantity >= 0`, réservation unique `(order_id, product_id)` |
| payments | payments | `order_id UNIQUE`, `idempotency_key UNIQUE`, `amount_cents > 0` |
| auth | users, roles, user_roles | mots de passe bcrypt |
| analytics | orders_window, warehouse_fill, alerts | écrit par Spark, lu par dashboard-api |

Les prix sont en **centimes entiers** partout (pas d'erreur d'arrondi flottant).

### 3.3 Index, partitionnement, contraintes

- `orders.orders` est **partitionnée par mois** sur `created_at` (16 partitions créées + partition par
  défaut ; `orders.ensure_month_partition()` à planifier chaque mois). Bénéfices : élagage de partitions
  sur les requêtes par période, archivage/suppression d'un mois en une opération.
- Index : `customer_id` (historique client), `(status, created_at DESC)` (filtre de l'onglet Commandes),
  `created_at DESC` (liste récente), `order_items(order_id)`, `order_items(product_id)`, index **partiel**
  `stock(quantity) WHERE quantity <= 20` (liste « bientôt en rupture »).
- Mesure : 27 ms → 0,98 ms sur la requête client avec 200 000 commandes (EXPLAIN ANALYZE, `docs/resultats.md`).
- Intégrité : CHECK sur quantités (1..100, ≥ 0), montants (≥ 0, > 0), statuts énumérés, emails, FK internes.
- **Transaction** : la commande, ses lignes et sa clé d'idempotence sont insérées dans une seule transaction.

### 3.4 Sauvegarde et restauration

`scripts/backup.sh` : `pg_dump -Fc` (cohérent, compressé) et `mongodump --gzip --archive`.
`scripts/restore-test.sh` : restauration dans des bases neuves `market_restore` et vérification du nombre de
lignes par table — test réussi. En production : WAL archiving + sauvegarde de base quotidienne (PITR),
rétention 30 jours, test de restauration mensuel automatisé.

## 4. Volet 2 — Data Lake & Lakehouse

### 4.1 Stockage objet RustFS (ADR-003)

Bucket `lake` sur RustFS, accédé en S3 par trois clients différents : Spark (`s3a://` via hadoop-aws),
boto3 (extraction, catalogue, rapports) et delta-rs (lecture Rust de la zone gold par catalog-api).
Cette diversité démontre que l'on ne dépend que de l'API S3 : basculer vers AWS S3 ne demande qu'un changement de `.env`.

### 4.2 Les quatre zones

| Zone | Rôle (cahier des charges) | Format | Règle de passage |
|---|---|---|---|
| landing | raw | JSON lines | extraction : complète (référentiels) ou incrémentale (`updated_at` / `created_at` > dernier état mémorisé dans `_state/extract.json`) |
| bronze | staging | Delta, append | typage, horodatage (`_batch_id`, `_ingested_at`, `_source_file`), **pseudonymisation** ; flux Kafka écrit directement par Spark Streaming |
| silver | curated | Delta, MERGE | dédoublonnage (dernière version par clé), contrôles qualité ; rejets dans `_quarantine` |
| gold | consumption | Delta, overwrite versionné | agrégats métier recalculés |

### 4.3 Ingestion batch et streaming

- **Batch** (`spark-batch`, toutes les 5 min) : `jobs/extract.py` puis `jobs/pipeline.py`. Le rôle
  PostgreSQL `lake_reader` est en lecture seule (`default_transaction_read_only`) et n'a pas accès au schéma auth.
- **Streaming** : la requête `bronze_events` écrit tous les topics Kafka dans `bronze/events`
  (partitionné par topic et jour) toutes les 30 s ; le batch nettoie ensuite ces événements vers
  `silver/order_events`, `silver/inventory_events` (logistique : raw puis curated) et `silver/click_events`.

### 4.4 Delta Lake (ADR-004)

Transactions ACID (pas de fichier à moitié écrit), MERGE pour les upserts, historique des versions.
Démonstration : `python -m jobs.time_travel gold/product_sales` affiche `DESCRIBE HISTORY`, la version 0
(`versionAsOf`) et la version actuelle ; `--restore 0` revient en arrière. La compaction `OPTIMIZE` de
`bronze/events` est faite à chaque batch pour éviter la multiplication des petits fichiers du streaming.

### 4.5 Qualité des données

Règles déclaratives par table (`jobs/quality.py`) : non-nullité, plages de valeurs, valeurs autorisées,
unicité de clé. Chaque ligne reçoit la liste des règles violées (`_dq_errors`) ; les lignes en erreur vont
en quarantaine, les autres en silver. Un rapport JSON par exécution (`_reports/quality/`) donne, par règle,
le nombre de lignes contrôlées et en échec. Le simulateur injecte volontairement 2 % de doublons et 1 %
d'événements corrompus pour que le rapport et la quarantaine soient démontrables.

### 4.6 Catalogue de données et gouvernance

`_catalog/catalog.json` est régénéré à chaque batch : jeu de données, zone, chemin, source, responsable,
description, données personnelles, nombre de lignes, version Delta, date de mise à jour, colonnes typées.
Les métadonnées descriptives sont versionnées avec le code (`spark/jobs/catalog.yml`).

### 4.7 Données personnelles

Dès la zone bronze (staging), l'email est remplacé par `customer_code = SHA-256(sel + email normalisé)` et le
nom est supprimé. Le sel est un secret (`PII_SALT` dans `.env`). Les zones silver/gold ne contiennent donc
aucune donnée directement identifiante ; la jointure reste possible par le code. Seule la zone landing
contient l'email en clair : son accès doit être restreint (politique de bucket) et sa rétention courte.

## 5. Volet 3 — Plateforme & API

### 5.1 Contract-first et versionnement (ADR-005)

Chaque API REST a son contrat `openapi.yaml` écrit avant le code ; FastAPI sert ce contrat (et non un
contrat généré) sur `/docs` et `/openapi.yaml`, et la gateway publie `/docs/<service>.yaml`. Le catalogue
est **schema-first** : `schema.graphql` est chargé par Ariadne, les résolveurs s'y attachent. Un test CI
vérifie que les routes du code et celles du contrat sont identiques et que chaque champ GraphQL porte une
règle de sécurité. Toutes les routes sont préfixées `/v1`.

### 5.2 API gateway

NGINX est l'unique point d'entrée (:8080). Pour chaque route protégée, `auth_request` interroge
`auth-api /v1/auth/verify` : jeton absent, invalide ou expiré → **401**. `limit_req` limite à 50 req/s par IP
(rafale 100) et 30 connexions/min sur le login → **429**. La gateway sert aussi l'écran et les contrats.

### 5.3 Authentification et autorisation (ADR-008)

- Login : mot de passe vérifié contre un hash **bcrypt** ; JWT HS256 de 15 minutes (`sub`, `roles`, `exp`,
  `iss`, `jti`) + refresh token de 7 jours (rôles relus en base au renouvellement).
- Autorisation dans chaque service par une dépendance réutilisable `require_role("analyst", "admin")` ;
  en GraphQL par la directive `@auth(requires: [...])` appliquée à chaque requête et mutation.
- Comptes techniques par clé d'API avec rôle `service_account` restreint par service (seul `orders-svc`
  peut réserver du stock ou encaisser, seul `catalog-svc` peut créer une ligne de stock).
- Propagation du jeton : dashboard-api appelle le stock avec le jeton de l'utilisateur, donc un
  catalog_manager reçoit 403 sur les entrepôts même via le dashboard.
- Chaque 401/403 est journalisé (date, utilisateur, méthode, chemin) ; les actions admin aussi.
- Matrice complète : `docs/rbac.md`.

### 5.4 Résilience (ADR-006)

| Pattern | Implémentation | Paramètres |
|---|---|---|
| Timeout | `httpx.Timeout` sur chaque client ; pool PostgreSQL avec timeout | 2 s ; 5 s |
| Retry | backoff exponentiel + jitter, seulement sur 5xx / erreurs réseau | 3 essais, 0,2 s × 2ⁿ |
| Circuit breaker | fermé → ouvert après 5 échecs → semi-ouvert après 15 s | métrique `circuit_breaker_state` |
| Bulkhead | sémaphore par dépendance | 20 appels simultanés, attente 0,5 s |

Le mode « chaos » de payments-api (`PUT /v1/payments/chaos`, admin) injecte erreurs ou latence pour la
démonstration : le circuit s'ouvre après 4 à 5 commandes et les réponses passent de ~800 ms à ~30 ms.

### 5.5 Saga et idempotence

La saga est orchestrée par orders-api (`orders_svc/saga.py`, testée unitairement avec de faux services) :
réservation → paiement → (si échec) libération du stock. Les trois étapes sont idempotentes, ce qui rend
les retries sûrs : `Idempotency-Key` sur la commande, réservation unique par commande et produit,
paiement unique par clé `order-{id}`. Un refus métier (> 200 €) n'est pas une panne et n'ouvre pas le circuit.

### 5.6 Observabilité

- Métriques Prometheus sur chaque service (requêtes, histogramme de latence, circuits, bulkhead, retries,
  issues de saga, événements publiés) + exporters NGINX et Kafka + métriques Spark (listener).
- Tableau de bord Grafana provisionné (22 panneaux : services, Kafka/Spark, indicateurs par rôle).
- Règles d'alerte : `ServiceDown`, `HighErrorRate`, `HighLatencyP95`, `CircuitBreakerOpen`,
  `KafkaConsumerLagHigh`, `StreamingStalled`, `PaymentsP99High`.
- Traces OpenTelemetry (FastAPI + httpx) dans Jaeger ; logs JSON avec `trace_id` pour passer d'un log à sa trace.
- L'onglet Observabilité interroge Prometheus et affiche, par service, p95, taux d'erreur ou débit et un statut OK/dégradé.

### 5.7 Boutique en ligne publique (ADR-009)

La page d'accueil est une boutique où un visiteur achète **sans compte** ; le bouton « Connexion » mène au
back-office (`/admin/`). Le service shop-api (sans base de données) appelle le catalogue et orders-api avec
le compte technique `shop-svc` : la commande suit **exactement la même saga** et publie les mêmes événements.
Sans aucun code spécifique côté Spark ou dashboard, un achat met donc à jour les KPI, l'histogramme horaire,
le stock, le remplissage des entrepôts, les alertes (rupture, paiement refusé, panier abandonné d'un visiteur
anonyme), Grafana, les traces Jaeger et, au batch suivant, la zone gold.

Sécurité de cette surface publique : 4 routes seulement, sans `auth_request` mais avec une limitation de débit
dédiée (20 req/s, 10 paiements/min par IP), en-têtes d'identité vidés par la gateway, validation stricte
(quantité ≤ 10, 20 lignes max, email), prix recalculé côté serveur, `Idempotency-Key` obligatoire. Le canal de
vente (`orders.channel` : boutique, simulateur, back-office, historique) est déduit du compte appelant ; il
alimente le filtre de l'onglet Commandes et la table `gold.channel_sales`.

## 6. Volet 4 — Traitement temps réel (ADR-007)

### 6.1 Topics Kafka

| Topic | Partitions | Clé | Producteurs |
|---|---|---|---|
| clickstream-events | 6 | session | site (simulateur), back-office |
| orders-events | 3 | commande | orders-api |
| inventory-events | 3 | **warehouse_id** | inventory-api |
| catalog-events | 1 | produit | catalog-api |
| alerts | 1 | alert_id | Spark |

Producteurs idempotents (`enable_idempotence=True`, `acks=all`).

### 6.2 Traitements

Six requêtes Spark (trigger 10 s, `maxOffsetsPerTrigger` = 20 000) : copie bronze, KPI par fenêtre d'une
minute (watermark 2 min), alertes de paiement, **fenêtres de session** pour les paniers abandonnés
(état conservé jusqu'au watermark), alertes de rupture, **fenêtre glissante** 1 min / 30 s pour le
remplissage des entrepôts (`max_by(units, event_time)`, alerte > 90 %), plus la détection de pic.

### 6.3 Tolérance aux pannes et exactly-once

- Un **checkpoint** par requête (offsets Kafka + état des fenêtres), sur un volume persistant.
- **Puits idempotents** : Delta (transactionnel), UPSERT par fenêtre, alertes à identifiant déterministe
  avec `ON CONFLICT DO NOTHING` (seules les nouvelles partent dans Kafka).
- **Comptage exact** : `collect_set(order_id)` dans l'état de la fenêtre — un événement dupliqué ne compte qu'une fois.
- Preuve : `kill -9` du conteneur pendant 40 s, redémarrage, comparaison minute par minute avec PostgreSQL :
  **écart 0**, reprise < 30 s (`docs/resultats.md`).

### 6.4 Cas d'usage démontrés

Rupture proche / rupture (logistique), échec de paiement, panier abandonné (marketing), pic de commandes,
saturation d'entrepôt > 90 %. Toutes les alertes apparaissent dans l'écran en direct (Kafka → SSE) et dans
l'historique (table `analytics.alerts`).

### 6.5 Monitoring du flux

Messages par seconde par topic (kafka-exporter), débit lu/traité par requête, **lag** (offsets disponibles −
offsets traités, calculé à chaque micro-batch), durée des micro-batches, événements en retard écartés par le
watermark, alertes émises par type, fraîcheur. Alertes Prometheus sur lag > 1 000 et streaming bloqué > 60 s.

## 7. Streaming et rôles : où le temps réel est utile

| Rôle | Adéquation | Ce que nous avons fait | Indicateurs suivis (Grafana) |
|---|---|---|---|
| service_account (paiement) | Très forte | événements idempotents, exactly-once, checkpoint rapide | p99 paiement (< 2 s), écart de comptage (0), reprise (< 30 s) |
| admin (exploitation) | Forte | scrape 5 s, alertes lag et circuit | lag (< 1 000), délai panne → alerte (< 10 s : règle `for: 10s`), erreurs (< 1 %) |
| logistics | Forte | fenêtre glissante 1 min, partition par warehouse_id, watermark court | fraîcheur (~10-20 s), mouvements de stock/s, alertes avant rupture |
| analyst | Moyenne | KPI pré-agrégés par fenêtre, OPTIMIZE Delta | fraîcheur (< 60 s), p95 API dashboard (< 500 ms) |
| catalog_manager | Faible | **pas de streaming** : API GraphQL classique ; événement `product_updated` publié pour d'éventuels caches | erreurs 4xx/5xx des mutations, délai de prise en compte (immédiat) |

Arbitrage : la démo met en avant la **logistique** (saturation, ruptures) où la latence se paie. Pour
l'analyst, un micro-batch de 10 s n'est pas indispensable : il est mutualisé avec la logistique sans coût
supplémentaire ; un batch à la minute suffirait. Le catalogue ne justifie pas de streaming.

## 8. Tests, intégration continue et sécurité du dépôt

- **Tests unitaires** : JWT (expiration, falsification, type de jeton), RBAC (401/403/200, moindre droit des
  comptes techniques), circuit breaker (ouverture, semi-ouverture), retry, bulkhead, client résilient (5xx vs 4xx),
  saga (succès, refus, indisponibilité, stock insuffisant), règles de paiement, alertes déterministes.
- **Tests de contrat** : routes OpenAPI = routes du code ; schéma GraphQL valide et entièrement protégé ;
  UNAUTHENTICATED / FORBIDDEN en GraphQL.
- **Tests Spark** : pseudonymisation, dédoublonnage, quarantaine et rapport qualité.
- **Parcours complet** : sécurité, idempotence, saga avec stock rendu, GraphQL, alimentation du dashboard par le streaming.
- **CI GitHub Actions** : lint (ruff), unitaires, Spark (Java 17), puis `docker compose up` et parcours complet.
- **Secrets** : uniquement dans `.env` (ignoré par git) ; `.env.example` ne contient que des valeurs de démo.
  Conteneurs applicatifs non-root ; seuls la gateway et les outils d'observabilité sont exposés.

## 9. Difficultés rencontrées et arbitrages

| Difficulté | Arbitrage |
|---|---|
| Spark interdit deux opérateurs à état en mode *update* (dédoublonnage + agrégation) | dédoublonnage **dans** l'agrégation via `collect_set(order_id)` : une seule étape avec état, comptage exact |
| Clé primaire d'une table partitionnée qui doit inclure la clé de partition | PK `(id, created_at)`, FK composite des lignes, table d'idempotence séparée |
| Rename coûteux sur stockage objet pour les checkpoints Spark | checkpoints sur volume local persistant ; données et journaux Delta sur RustFS |
| NGINX open source ne valide pas les JWT | `auth_request` vers auth-api (≈ 2 ms par appel) ; services qui revalident le jeton (défense en profondeur) |
| Alertes rejouées après crash | identifiant déterministe + `ON CONFLICT DO NOTHING`, publication Kafka des seules alertes nouvelles |
| Le catalogue doit refléter la zone gold sans dépendre de Spark | lecture Delta directe en Rust (delta-rs) avec cache 60 s et mode dégradé |
| Fenêtre de session de 30 min trop longue pour une démo | paramètre `ABANDONED_CART_GAP` (2 min en démo, 30 min en production) |
| Ressources d'un poste étudiant | Spark en mode local (un conteneur streaming, un batch), Kafka mono-nœud ; le passage à l'échelle est décrit ci-dessous |

**Simplifications assumées** : Kafka et RustFS mono-nœud (réplication 1), Spark en `local[*]`, pas de
transactional outbox, pas de Loki pour centraliser les logs (logs JSON lisibles via `docker compose logs`),
clé JWT symétrique.

## 10. Montée en charge (soldes, Black Friday) et évolutions

- Kafka : 3 brokers, réplication 3, `min.insync.replicas=2`, plus de partitions sur `clickstream-events` ; ajouter des partitions fait baisser le lag (indicateur Grafana).
- Spark : cluster (Kubernetes ou standalone), `maxOffsetsPerTrigger` pour la back-pressure, autoscaling des exécuteurs.
- Services : sans état → réplicas horizontaux derrière la gateway ; PostgreSQL : réplicas en lecture pour les écrans, PgBouncer.
- RustFS distribué (erasure coding) ; politique de cycle de vie sur `landing`.
- Sécurité : RS256, rotation des clés, liste de révocation, mTLS interne, secrets dans un coffre (Vault).
- Fiabilité : transactional outbox (Debezium) pour les événements, job de réconciliation des sagas.
- Antifraude < 2 s : Flink ou Spark en mode continu pour ce seul flux.

## 11. Annexes

- ADR : `docs/adr/ADR-001` à `ADR-008` (au moins un par volet).
- Architecture détaillée et diagrammes : `docs/architecture.md`.
- Matrice des droits : `docs/rbac.md`. Catalogue de données : `docs/data-catalog.md`.
- Résultats mesurés : `docs/resultats.md`. Scénario de soutenance : `docs/demo-soutenance.md`.
- Contrats : `services/*/openapi.yaml`, `services/catalog_svc/schema.graphql`.
