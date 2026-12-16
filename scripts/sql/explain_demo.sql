-- =====================================================================
--  Démo des index avec EXPLAIN (volet 1).
--  Lancement : docker compose exec -T postgres psql -U postgres -d market -f /scripts/explain_demo.sql
--  1) on ajoute 200 000 commandes "anciennes" (2026-01 à 2026-06) pour avoir du volume ;
--  2) on mesure la requête "commandes d'un client" SANS index, puis AVEC index ;
--  3) on montre l'élagage de partitions (partition pruning) sur une requête par date.
-- =====================================================================
\timing on
SET search_path = orders;

-- Données de volume (une seule fois)
INSERT INTO customers (name, email)
SELECT 'Client bench ' || g, 'bench' || g || '@example.com' FROM generate_series(1, 5000) g
ON CONFLICT (email) DO NOTHING;

INSERT INTO orders (customer_id, status, total_cents, created_at, updated_at)
SELECT c.id, 'DELIVERED', (random() * 20000)::int, ts, ts
FROM (SELECT timestamptz '2026-01-01' + random() * interval '180 days' AS ts,
             (SELECT min(id) FROM customers WHERE email LIKE 'bench%') + floor(random() * 5000)::int AS cid
        FROM generate_series(1, 200000)) s
JOIN customers c ON c.id = s.cid
WHERE (SELECT count(*) FROM orders WHERE created_at < '2026-07-01') < 200000;
ANALYZE orders;

\echo '==================== AVANT : sans index sur customer_id ===================='
DROP INDEX IF EXISTS idx_orders_customer;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON)
SELECT id, status, total_cents, created_at FROM orders
 WHERE customer_id = (SELECT min(id) + 42 FROM customers WHERE email LIKE 'bench%')
 ORDER BY created_at DESC LIMIT 20;

\echo '==================== APRÈS : avec index sur customer_id ===================='
CREATE INDEX idx_orders_customer ON orders (customer_id);
ANALYZE orders;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY ON)
SELECT id, status, total_cents, created_at FROM orders
 WHERE customer_id = (SELECT min(id) + 42 FROM customers WHERE email LIKE 'bench%')
 ORDER BY created_at DESC LIMIT 20;

\echo '==================== Partitionnement : seule la partition de mars est lue ===================='
EXPLAIN (COSTS OFF)
SELECT count(*), sum(total_cents) FROM orders
 WHERE created_at >= '2026-03-01' AND created_at < '2026-04-01';
