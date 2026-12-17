# ADR-005 — Découpage en microservices, API contract-first et gateway NGINX

**Statut :** acceptée · **Volet :** 3 (plateforme & API)

## Contexte
Quatre domaines (commandes, stock, paiement, catalogue) + authentification, chacun propriétaire de ses données.
Besoin d'au moins une API REST et une API GraphQL, versionnées, documentées avant le code, derrière une porte d'entrée unique.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **NGINX + auth_request** | léger, rate limiting natif, vérification déléguée à auth-api | pas de validation JWT native (version OSS) |
| Kong | plugins JWT, rate limit, Prometheus | base ou config déclarative en plus, secrets dans la config |
| Traefik | découverte Docker, forwardAuth | rate limiting moins fin |

## Décision
- 6 services FastAPI (auth, orders, inventory, payments, catalog, dashboard), une image Python commune, un module par service.
- **Contract-first** : `openapi.yaml` écrit à la main pour chaque API REST (servi sur `/docs` et `/openapi.yaml`),
  `schema.graphql` chargé par Ariadne (schema-first) pour le catalogue. Un test CI vérifie que code et contrat correspondent.
- Versionnement dans l'URL : `/v1/...`, `/v1/graphql`.
- Gateway NGINX : `auth_request` vers `auth-api /v1/auth/verify` (JWT ou clé d'API → 401), `limit_req`
  (50 req/s par IP, 30 logins/min → 429), routage, écran statique.
- Les services se parlent **uniquement par API** sur le réseau interne, avec une clé d'API de compte technique.

## Conséquences
- (+) Double contrôle : la gateway authentifie (401), chaque service autorise (403) → défense en profondeur.
- (+) Panne d'un service isolée (bulkhead, circuit breaker côté appelant).
- (−) Pas de jointure entre services : orders-api appelle le catalogue pour les noms de produits (mode dégradé si indisponible).
- (−) Une sous-requête d'authentification par appel (~2 ms) ; plan B : validation JWT locale à la gateway (OpenResty / Kong) si la charge augmente.
