# ADR-004 — Delta Lake et organisation en 4 zones (landing / bronze / silver / gold)

**Statut :** acceptée · **Volet :** 2 (lakehouse)

## Contexte
Il faut garder l'historique, éviter les fichiers écrits à moitié, revenir à une version antérieure,
et fusionner (upsert) des extractions incrémentales. Les données personnelles doivent être protégées dès la zone staging.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **Delta Lake** | ACID, MERGE, time travel, OPTIMIZE, puits streaming exactly-once, lecteur Rust (delta-rs) | lié à l'écosystème Spark pour l'écriture |
| Apache Iceberg | multi-moteurs, évolution de partitions | catalogue supplémentaire à opérer (REST/Hive) |
| Parquet seul | simple | pas de transaction, pas d'historique, fichiers partiels possibles |

## Décision
Delta Lake 3.2 avec Spark 3.5. Zones : `landing` (raw, JSON tel quel) → `bronze` (staging : typé,
historisé, email → `customer_code` SHA-256 salé, nom supprimé) → `silver` (curated : dédoublonné,
contrôlé, MERGE ; erreurs en `_quarantine`) → `gold` (consumption : agrégats).
Catalogue de données `lake/_catalog/catalog.json` régénéré à chaque batch (source, responsable, date, lignes, version, colonnes).

## Conséquences
- (+) Time travel démontrable : `python -m jobs.time_travel gold/product_sales [--restore N]`.
- (+) Le streaming écrit dans `bronze/events` en exactly-once (journal de transactions Delta + checkpoint).
- (−) Petits fichiers (micro-batch 30 s) → compaction `OPTIMIZE` à chaque batch.
- (−) VACUUM non automatisé pour conserver l'historique (à planifier, rétention 7 jours).
