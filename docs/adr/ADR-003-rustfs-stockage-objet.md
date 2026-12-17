# ADR-003 — RustFS comme stockage objet S3 du data lake (à la place de MinIO)

**Statut :** acceptée · **Volet :** 2 (data lake)

## Contexte
Le lac doit vivre sur un stockage objet compatible S3, pas sur un disque local. MinIO était l'option
habituelle, mais en 2025 son édition communautaire a été fortement réduite (console d'administration
retirée, distribution des images arrêtée, passage en maintenance) : risque de pérennité pour le projet.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **RustFS** | compatible S3, écrit en Rust (mémoire sûre, binaire léger), licence Apache 2.0, console web | projet plus jeune, écosystème plus petit |
| MinIO | très répandu, documenté | édition communautaire en maintenance, licence AGPL |
| AWS S3 | managé, durable | coût, dépendance au cloud, pas de démo hors ligne |

## Décision
RustFS 1.0.7 (`rustfs/rustfs`), bucket `lake`, accès path-style. Les clients ne dépendent que de
l'API S3 : Spark (hadoop-aws `s3a://`), boto3 (extraction), delta-rs (lecture gold par catalog-api).
Changer pour S3 ou MinIO = changer `S3_ENDPOINT` et les clés dans `.env`.

## Conséquences
- (+) Aucun verrouillage : le code ne connaît que S3.
- (+) Validé de bout en bout : écritures Delta (Spark), checkpoints de transaction, OPTIMIZE, time travel, lecture delta-rs.
- (−) Un seul nœud en démo (pas d'erasure coding) → en production, déploiement distribué 4+ nœuds.
- (−) Les checkpoints Spark sont sur un volume local (rename S3 coûteux) ; plan B : checkpoints sur S3 si plusieurs nœuds Spark.
