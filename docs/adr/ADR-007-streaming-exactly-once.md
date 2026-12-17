# ADR-007 — Spark Structured Streaming sur Kafka, garantie exactly-once

**Statut :** acceptée · **Volet :** 4 (temps réel)

## Contexte
Calculer les ventes par fenêtre, détecter ruptures, paiements en échec, paniers abandonnés et
saturation d'entrepôt, en quelques secondes, sans perdre ni compter deux fois un événement, même après un crash.

## Options
| Option | Points forts | Points faibles |
|---|---|---|
| **Spark Structured Streaming** | même moteur que le batch, fenêtres/sessions/watermark, puits Delta exactly-once | micro-batch (latence ~10 s), JVM lourde |
| Apache Flink | vrai streaming événement par événement, état riche | second moteur à opérer |
| Kafka Streams | léger, exactly-once Kafka→Kafka | Java uniquement, pas d'écriture Delta native |

## Décision
Spark 3.5, 6 requêtes, trigger 10 s, `maxOffsetsPerTrigger` (back-pressure), un **checkpoint** par requête
(volume `/checkpoints`). Exactly-once = **source rejouable** (offsets Kafka dans le checkpoint) +
**puits idempotents** :
- Delta (bronze) : exactly-once natif ;
- PostgreSQL : UPSERT par clé de fenêtre (`window_start`, `warehouse_id`) ;
- alertes : identifiant déterministe (`payment_failed-42`) + `ON CONFLICT DO NOTHING` ; seules les alertes réellement nouvelles sont publiées sur Kafka ;
- comptage : `collect_set(order_id)` dans l'état de la fenêtre → un événement dupliqué ne compte qu'une fois.
Watermark 2 min (commandes, entrepôts), 1 min (sessions). Producteurs Kafka idempotents (`enable_idempotence`, `acks=all`).

## Conséquences
- (+) Prouvé : `kill -9` du streaming pendant 40 s puis redémarrage → écart de comptage 0 sur toutes les minutes (`docs/resultats.md`).
- (+) Lag, débit, durée de batch et événements en retard exportés vers Prometheus (StreamingQueryListener).
- (−) Latence de bout en bout ~10-20 s : suffisant pour logistique/BI (cibles 5 s p95 et 60 s) mais pas pour l'antifraude < 2 s → plan B : Flink ou trigger continu pour ce cas.
- (−) Une alerte écrite en base puis crash avant l'envoi Kafka n'est pas republiée (elle reste visible dans l'écran via la base).
