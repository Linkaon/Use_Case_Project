# ADR-009 — Boutique en ligne publique branchée sur la même saga

- Statut : accepté
- Volet : 3 (plateforme & API), impact volets 1, 2 et 4

## Contexte

La plateforme n'avait qu'un back-office réservé aux employés ; les commandes venaient du simulateur.
On veut une vraie vitrine où un visiteur achète **sans compte**, placée avant la page de connexion, et dont
les achats se répercutent sur tous les indicateurs (KPI, stock, alertes, data lake, observabilité).

## Options

1. Le navigateur appelle directement orders-api : impossible sans jeton, et exposer orders-api en public
   ouvrirait la lecture de toutes les commandes.
2. Créer un compte utilisateur par visiteur : lourd pour un achat ponctuel, hors du besoin.
3. **Un service « BFF » public, shop-api**, qui ne possède aucune donnée et appelle les autres services
   avec un compte technique au moindre droit.

## Décision

Option 3.
- La gateway expose `/v1/shop/*` sans `auth_request`, avec une limitation de débit dédiée (20 req/s,
  10 paiements/min par IP) et en vidant les en-têtes d'identité entrants.
- shop-api utilise la clé `shop-svc` : lecture du catalogue (GraphQL), `POST /v1/customers` (client retrouvé
  par email, réservé à ce compte) et `POST /v1/orders`. Le prix est toujours recalculé par orders-api.
- Le paiement exige une `Idempotency-Key` générée par le navigateur et réutilisée en cas de nouvel essai :
  un double clic ou une coupure réseau ne débite jamais deux fois.
- La navigation (vues, ajouts au panier) et le checkout sont publiés dans `clickstream-events` avec
  `source = website` : les paniers abandonnés de la boutique sont détectés par le même job Spark.
- `orders.channel` est déduit du compte appelant (jamais fourni par le client) pour distinguer les canaux.
- Le back-office est déplacé sous `/admin/` ; la boutique devient la page d'accueil.

## Conséquences

- (+) Aucun code spécifique côté Spark ou dashboard : la boutique alimente tout via les flux existants.
- (+) Surface publique minimale : 4 routes validées strictement, aucune lecture de données personnelles.
- (−) Un service de plus à superviser (ajouté à Prometheus et à l'onglet Observabilité).
- (−) Pas de suivi de commande côté client (hors périmètre ; possible plus tard avec un lien signé par email).
