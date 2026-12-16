# Market — plateforme data end-to-end (retail e-commerce)

Projet final du Bloc 1 : stockage SQL/NoSQL, data lake / lakehouse, microservices et API, temps réel.
Une **boutique en ligne publique** (achat sans compte) et un back-office à 5 onglets (vue d'ensemble,
commandes, catalogue, logistique, observabilité) qui affiche des données venant **réellement** des bases,
des API et du flux Kafka. Chaque achat fait dans la boutique se retrouve dans les KPI, le stock, les
alertes, Grafana et le data lake.

> Le stockage objet du data lake est **RustFS** (serveur S3 écrit en Rust), à la place de MinIO.

## Démarrage (une seule commande)

Prérequis : Docker Desktop (ou Docker Engine + Compose v2) avec **8 Go de RAM** alloués, ports libres :
8080, 3000, 9090, 16686, 9000, 9001, 4040, 4041, 29092.

```bash
cp .env.example .env        # une seule fois (sous Windows : copy .env.example .env)
docker compose up -d --build
```

Le premier démarrage prend 3 à 5 minutes (construction des images).
Le simulateur commence à passer des commandes dès que la gateway répond.

| Quoi | URL | Identifiants |
|---|---|---|
| **Boutique en ligne** (publique) | http://localhost:8080 | aucun compte : nom + email au paiement |
| **Back-office** (5 onglets) | http://localhost:8080/admin/ (bouton « Connexion » de la boutique) | `admin@market.local` / `Admin123!` (voir `.env`) |
| Grafana (tableau de bord) | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus (alertes) | http://localhost:9090/alerts | — |
| Jaeger (traces OpenTelemetry) | http://localhost:16686 | — |
| Console RustFS (data lake) | http://localhost:9001 | `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` |
| Spark UI streaming / batch | http://localhost:4040 · :4041 | — |
| Contrats d'API | http://localhost:8080/docs/orders.yaml (…inventory, payments, auth, dashboard, shop), /docs/catalog.graphql | — |

Comptes de démonstration (mots de passe dans `.env`) : `admin@`, `catalog@` (catalog_manager),
`analyst@`, `logistics@market.local`. Les comptes techniques (orders-svc, catalog-svc, simulator, shop-svc)
utilisent une clé d'API (`X-API-Key`).

## Architecture

```
 Boutique (visiteurs) ──► gateway /v1/shop/* (public, débit limité) ──► shop-api ──► orders-api (même saga)
                                                                          └──clics──► Kafka
 Simulateur ──clics──► Kafka ◄──événements── orders / inventory / catalog
     │                   │  ▲
     │ commandes         │  └── alertes ──► dashboard-api ──SSE──► Écran
     ▼                   ▼
 API gateway (NGINX) ◄── Spark Structured Streaming ──► PostgreSQL analytics (KPI, alertes)
  │ JWT + rate limit      │
  ├─► auth-api            └──► Bronze (Delta sur RustFS)
  ├─► orders-api ──► catalog-api (GraphQL, MongoDB) ──► inventory-api
  │        ├──────► inventory-api (PostgreSQL inventory)
  │        └──────► payments-api  (PostgreSQL payments)
  └─► dashboard-api

 PostgreSQL + MongoDB ──extract──► Landing ─► Bronze ─► Silver ─► Gold (Spark batch, Delta, RustFS)
                                                                 └──► catalog-api (ventes 7 j)
```

Détails : [docs/architecture.md](docs/architecture.md). Choix argumentés : [docs/adr](docs/adr).

| Service | Port interne | Données | Rôle |
|---|---|---|---|
| gateway (NGINX) | 8080 (exposé) | — | porte d'entrée, vérifie le JWT (auth_request), limite le débit, sert l'écran |
| auth-api | 8000 | PostgreSQL `auth` | login, JWT 15 min + refresh, utilisateurs / rôles |
| orders-api | 8000 | PostgreSQL `orders` | commandes, saga (prix → stock → paiement), idempotence |
| inventory-api | 8000 | PostgreSQL `inventory` | stock, entrepôts, réservation / libération |
| payments-api | 8000 | PostgreSQL `payments` | paiement idempotent, refus > 200 € |
| catalog-api | 8000 | MongoDB `catalog` + Gold | API GraphQL contract-first |
| dashboard-api | 8000 | PostgreSQL `analytics` | écrans, alertes temps réel (SSE), observabilité |
| shop-api | 8000 | aucune (appelle catalog + orders) | boutique publique : produits, panier → commande, navigation → Kafka |
| spark-streaming | 4040, 9108 | Kafka → analytics + bronze | fenêtres, watermark, état, checkpoint |
| spark-batch | 4041 | landing → gold | qualité, quarantaine, catalogue, time travel |

## Démonstrations (soutenance)

```bash
python scripts/demo.py auth          # 401 sans jeton / jeton expiré, 403 mauvais rôle, 201 bon rôle
python scripts/demo.py idempotence   # même Idempotency-Key -> une seule commande
python scripts/demo.py saga          # paiement > 200 € refusé -> stock rendu
python scripts/demo.py breaker       # panne du paiement -> circuit breaker ouvert
python scripts/demo.py saturation    # entrepôt > 90 % -> alerte en direct
python scripts/demo.py graphql       # GraphQL : lecture, mutation autorisée / interdite
python scripts/demo.py checkpoint    # kill -9 du streaming -> reprise sans perte ni doublon
python scripts/demo.py exactly-once  # comptes Spark = comptes en base, minute par minute
python scripts/demo.py boutique      # achat dans la boutique publique -> KPI, stock et alertes du back-office
```

### Voir l'effet de la boutique sur les graphiques

Le simulateur passe environ une commande par seconde : un achat isolé se voit dans l'onglet Commandes
(filtre « Boutique en ligne ») mais se noie dans les KPI. Pour une démonstration nette, mettez le
simulateur en pause, achetez dans la boutique, puis relancez-le :

```bash
docker compose stop simulator     # puis acheter sur http://localhost:8080
docker compose start simulator
```

| Action dans la boutique | Effet visible (délai) |
|---|---|
| Achat payé | Vue d'ensemble : commandes du jour, CA, panier moyen, histogramme horaire (~10–20 s) ; Commandes : ligne canal « boutique » (immédiat) |
| Achat qui fait passer un produit sous son seuil | alerte `low_stock` / `out_of_stock` en direct, liste « bientôt en rupture » (~10 s) |
| Panier > 200 € | paiement refusé, alerte `payment_failed`, KPI « paiements échoués », stock rendu |
| Ajout au panier sans payer | alerte `abandoned_cart` « visiteur anonyme » après 2 min d'inactivité (+ watermark) |
| Tout achat | Logistique : remplissage de l'entrepôt ; Observabilité/Grafana : débit de shop-api et orders-api ; Jaeger : trace shop → orders → catalog/inventory/payments |
| Batch suivant (≤ 5 min) | data lake : `gold.channel_sales` (CA par canal), `gold.product_sales` → « ventes 7 jours » du catalogue |

Autres : `make explain` (index avant/après), `make backup && make restore` (sauvegarde + restauration
testée), `make time-travel` (Delta Lake), `make spike` (pic de commandes x20), `make batch`.
Le déroulé complet est dans [docs/demo-soutenance.md](docs/demo-soutenance.md).

## Tests et intégration continue

```bash
pip install -r requirements-dev.txt
pytest -q tests/unit            # JWT/RBAC, résilience, saga, alertes, contrats OpenAPI/GraphQL
pytest -q tests/spark           # transformations Spark (Java requis)
E2E=1 pytest -q tests/e2e       # parcours complet sur la plateforme démarrée
```

La CI GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) lance le lint, les tests
unitaires, les tests Spark, puis démarre la plateforme avec docker compose et exécute le parcours complet.

## Sécurité

- Aucun secret dans le dépôt : tout est dans `.env` (ignoré par git). `.env.example` ne contient que des valeurs de démo.
- Mots de passe hachés avec bcrypt ; JWT signé (HS256) avec `sub`, `roles`, `exp` (jamais d'email).
- Un rôle PostgreSQL par service (un service ne voit que son schéma) ; rôles applicatifs RBAC sur les API.
- Emails clients pseudonymisés (SHA-256 salé) dès la zone bronze (staging) du lac.

## Arborescence

```
docker-compose.yml   .env.example   README.md
infra/      postgres (schémas, rôles, seed) · mongo · nginx (gateway + écran) · prometheus · grafana
services/   market_common (auth, résilience, observabilité) · auth_svc · orders_svc · inventory_svc
            payments_svc · catalog_svc · dashboard_svc · simulator      (+ contrats openapi.yaml / schema.graphql)
spark/      jobs : streaming · extract · pipeline · quality · alerts · sinks · metrics · time_travel
scripts/    demo.py · backup.sh · restore-test.sh · sql/explain_demo.sql
tests/      unit · spark · e2e
docs/       architecture · adr/ · rbac · data-catalog · demo-soutenance · resultats · dossier-technique
```

## Arrêt

```bash
docker compose down        # garde les données
docker compose down -v     # supprime aussi les volumes (repart de zéro)
```
