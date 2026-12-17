# ADR-008 — Authentification JWT et autorisation RBAC

**Statut :** acceptée · **Volet :** transverse (sécurité des API)

## Contexte
Savoir qui appelle (401) et ce qu'il a le droit de faire (403), pour l'écran, les API REST et GraphQL, et les appels entre services.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **JWT HS256 émis par auth-api** | simple, sans état, vérifiable partout | révocation seulement à l'expiration (15 min) |
| Keycloak (OIDC) | standard complet, SSO | service lourd à opérer pour le prototype |
| Sessions serveur | révocation immédiate | état partagé entre services |

## Décision
- `POST /v1/auth/login` → JWT 15 min (`sub`, `roles`, `exp`, `iss`, `jti`, jamais d'email) + refresh 7 jours ; mots de passe **bcrypt** (coût 12).
- Gateway : vérifie signature + expiration (401). Services : `require_role(...)` réutilisable (403), refus journalisés.
- GraphQL : directive `@auth(requires: [...])` déclarée dans le contrat et appliquée à **chaque** champ racine ; erreurs `UNAUTHENTICATED` / `FORBIDDEN`.
- Comptes techniques : clé d'API (`X-API-Key`) → rôle `service_account`, restreint par service (`services={"orders-svc"}` pour réserver du stock).
- Secrets (clé JWT, mots de passe de démo, clés d'API) uniquement dans `.env`.

## Conséquences
- (+) Même jeton pour REST et GraphQL ; propagation du jeton utilisateur (dashboard → stock) : les droits de l'utilisateur s'appliquent jusqu'au bout.
- (−) Clé symétrique partagée entre auth-api et services → plan B : RS256 (clé privée seulement dans auth-api, clé publique ailleurs).
- (−) Pas de liste de révocation : un jeton volé reste valide ≤ 15 min.
