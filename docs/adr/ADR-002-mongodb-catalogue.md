# ADR-002 — MongoDB pour le catalogue produits

**Statut :** acceptée · **Volet :** 1 (stockage)

## Contexte
Les produits n'ont pas les mêmes caractéristiques : autonomie pour un casque, pointure pour une
chaussure, puissance pour un chargeur. Le catalogue est surtout lu (écran, commandes), écrit rarement,
et l'écran veut des fiches complètes en une lecture.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **MongoDB** | document = fiche produit complète, champ `attributes` libre, index texte | pas de FK, transactions plus lourdes |
| PostgreSQL + JSONB | une seule technologie, FK possibles | mélange OLTP strict / schéma libre dans le même moteur, moins naturel pour le catalogue |
| Modèle EAV relationnel | 100 % SQL | requêtes complexes et lentes |

## Décision
MongoDB 7, base `market`, collection `catalog`, utilisateur dédié `catalog_svc` (readWrite sur `market` uniquement).
Validation `$jsonSchema` sur les champs communs (`product_id` entier unique, `price_cents ≥ 0`,
`status ∈ {active, inactive}`), `attributes` libre. Index : unique `product_id`, simple `category`,
texte `(name, description)` en français. Les prix sont en **centimes** comme dans PostgreSQL.
Au sens CAP : le catalogue tolère une cohérence légèrement différée (lecture surtout) ; disponibilité privilégiée.

## Conséquences
- (+) Ajouter une caractéristique ne demande aucune migration.
- (−) Pas de clé étrangère : le lien `product_id` avec `order_items` et `stock` est **vérifié par le code**
  (orders-api refuse un produit inconnu ou inactif ; catalog-api crée la ligne de stock via l'API Stock et annule la création si l'appel échoue).
- (−) Archivage logique (`status = inactive`) plutôt que suppression, pour garder l'historique des commandes cohérent.
- Sauvegarde : `mongodump --gzip --archive`, restauration testée dans `market_restore`.
