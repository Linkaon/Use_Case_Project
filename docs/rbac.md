# Rôles et matrice des droits (RBAC)

Deux niveaux à ne pas confondre :
- **rôles PostgreSQL** (un par service : `orders_svc`, `inventory_svc`, `payments_svc`, `auth_svc`, `analytics_svc`, `lake_reader`) : ils protègent les **tables** ;
- **rôles applicatifs** (dans le JWT) : ils protègent les **API**.

## Rôles applicatifs

| Rôle | Qui | Peut | Ne peut pas |
|---|---|---|---|
| admin | responsable plateforme | tout lire/écrire, gérer utilisateurs et rôles, observabilité, mode chaos | — (chaque action est tracée : `event=admin_action`) |
| catalog_manager | équipe catalogue | créer/modifier/archiver produits et prix, lire les stocks | lire paiements/commandes, modifier stocks/entrepôts |
| analyst | BI / marketing | lire commandes, catalogue, stocks, entrepôts, chiffres du jour | écrire quoi que ce soit |
| logistics | logistique | lire commandes, lire et mettre à jour stocks et entrepôts | modifier le catalogue ou les prix |
| service_account | compte technique (clé d'API) | uniquement les appels de son service | se connecter à l'écran (pas de mot de passe) |

Comptes techniques : `orders-svc` (prix, réservation/libération, paiement), `catalog-svc` (création de
ligne de stock), `simulator` (commandes, réassort, avancement des commandes), `shop-svc` (boutique
publique : lecture du catalogue, création du client par email, création de commande).

## Matrice (L = lire, E = écrire, — = 403)

| Action (API) | admin | catalog_manager | analyst | logistics | service_account |
|---|---|---|---|---|---|
| GET /v1/orders, /v1/orders/{id} | L | — | L | L | L |
| POST /v1/orders | E | — | — | — | E |
| PATCH /v1/orders/{id}/status | E | — | — | — | E |
| GET /v1/customers | L | — | L | — | L |
| POST /v1/customers (client de la boutique) | E | — | — | — | E (shop-svc) |
| GraphQL : products, product, categories | L | L | L | L | L |
| GraphQL : topProducts (zone gold) | L | L | L | L | — |
| GraphQL : createProduct, updateProduct, archiveProduct | E | E | — | — | — |
| GET /v1/stock, /v1/stock/{id}, /v1/stock/summary | L | L | L | L | L |
| POST /v1/stock (nouvelle ligne) | E | — | — | — | E (catalog-svc) |
| PUT /v1/inventory/{id} | E | — | — | E | E |
| POST /v1/stock/reserve, /release | E | — | — | — | E (orders-svc) |
| GET /v1/warehouses | L | — | L | L | — |
| POST /v1/payments, GET /v1/payments/{id} | E/L | — | — | — | E (orders-svc) |
| PUT /v1/payments/chaos | E | — | — | — | — |
| GET /v1/dashboard/summary, /v1/alerts, /v1/alerts/stream | L | L | L | L | — |
| GET /v1/dashboard/logistics | L | — | L | L | — |
| GET /v1/dashboard/observability | L | — | — | — | — |
| POST /v1/admin/users, /v1/admin/roles | E | — | — | — | — |

**Boutique publique** (`/v1/shop/products`, `/categories`, `/events`, `/checkout`) : accessible **sans jeton**
par tout visiteur ; la gateway applique 20 req/s par IP (10 paiements/min) et vide les en-têtes `Authorization`
et `X-API-Key` entrants. shop-api agit ensuite avec son propre compte technique `shop-svc` : un visiteur ne
peut donc rien faire d'autre qu'acheter au prix du catalogue (prix toujours recalculé par orders-api).

Implémentation : `market_common/auth.py` (`require_role(*roles, services=...)`), directive GraphQL
`@auth(requires: [...])` dans `services/catalog_svc/schema.graphql`. Principe du moindre droit : en cas de doute, refus.
Chaque 401/403 est journalisé avec date, utilisateur, méthode et chemin :

```bash
docker compose logs orders-api catalog-api auth-api | grep access_denied
```
