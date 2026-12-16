-- =====================================================================
--  Données de démonstration (entrepôts, stocks, clients, historique 30 j)
--  Les product_id 1..20 correspondent aux documents du catalogue MongoDB.
-- =====================================================================

INSERT INTO inventory.warehouses (id, name, capacity_units) VALUES
    (1, 'Paris-Nord',    4000),
    (2, 'Lyon-Est',      2500),
    (3, 'Marseille-Sud', 1500);
SELECT setval('inventory.warehouses_id_seq', 3);

-- Marseille-Sud démarre à ~86 % de remplissage : une livraison suffit à dépasser 90 %.
INSERT INTO inventory.stock (product_id, warehouse_id, quantity, low_stock_threshold) VALUES
    (1, 1, 400, 20), (2, 1, 500, 20), (5, 1, 300, 15), (9, 1, 600, 30), (10, 1, 700, 30), (11, 1, 400, 20), (15, 1, 200, 10),
    (3, 2, 250, 15), (6, 2,   8, 10), (7, 2, 300, 15), (12, 2, 350, 15), (16, 2, 400, 20), (18, 2,   5, 10), (19, 2, 300, 15),
    (4, 3,   6, 5),  (8, 3, 250, 10), (13, 3, 300, 15), (14, 3, 350, 15), (17, 3,   3, 5),  (20, 3, 380, 15);

INSERT INTO orders.customers (name, email) VALUES
    ('Léa Martin','lea.martin@example.com'), ('Hugo Bernard','hugo.bernard@example.com'),
    ('Chloé Dubois','chloe.dubois@example.com'), ('Lucas Thomas','lucas.thomas@example.com'),
    ('Emma Robert','emma.robert@example.com'), ('Louis Richard','louis.richard@example.com'),
    ('Manon Petit','manon.petit@example.com'), ('Gabriel Durand','gabriel.durand@example.com'),
    ('Camille Leroy','camille.leroy@example.com'), ('Jules Moreau','jules.moreau@example.com'),
    ('Inès Simon','ines.simon@example.com'), ('Adam Laurent','adam.laurent@example.com'),
    ('Sarah Lefebvre','sarah.lefebvre@example.com'), ('Raphaël Michel','raphael.michel@example.com'),
    ('Jade Garcia','jade.garcia@example.com'), ('Arthur David','arthur.david@example.com'),
    ('Louise Bertrand','louise.bertrand@example.com'), ('Nathan Roux','nathan.roux@example.com'),
    ('Alice Vincent','alice.vincent@example.com'), ('Paul Fournier','paul.fournier@example.com'),
    ('Zoé Morel','zoe.morel@example.com'), ('Ethan Girard','ethan.girard@example.com'),
    ('Lina André','lina.andre@example.com'), ('Tom Lefèvre','tom.lefevre@example.com'),
    ('Mila Mercier','mila.mercier@example.com'), ('Noah Dupont','noah.dupont@example.com'),
    ('Rose Lambert','rose.lambert@example.com'), ('Léo Bonnet','leo.bonnet@example.com'),
    ('Anna François','anna.francois@example.com'), ('Sacha Martinez','sacha.martinez@example.com');

-- Historique : ~2 400 commandes réparties sur les 30 derniers jours (reproductible)
SELECT setseed(0.42);

CREATE TEMP TABLE price_list (product_id int, price int);
INSERT INTO price_list VALUES
    (1,7999),(2,4999),(3,8999),(4,24999),(5,8999),(6,12999),(7,3999),(8,14999),(9,3499),(10,1299),
    (11,3999),(12,1999),(13,19999),(14,5999),(15,10999),(16,4999),(17,32999),(18,6999),(19,5999),(20,12999);

DO $$
DECLARE
    i int;
    o_id bigint;
    o_ts timestamptz;
    n_items int;
    total int;
    p int;
    q int;
    pr int;
    st text;
BEGIN
    FOR i IN 1..2400 LOOP
        o_ts := now() - (random() * interval '30 days') - interval '1 hour';
        INSERT INTO orders.orders (customer_id, status, total_cents, created_at, updated_at)
        VALUES (1 + floor(random() * 30)::int, 'PENDING', 0, o_ts, o_ts)
        RETURNING id INTO o_id;

        total := 0;
        n_items := 1 + floor(random() * 3)::int;
        FOR p IN SELECT product_id FROM price_list ORDER BY random() LIMIT n_items LOOP
            q := 1 + floor(random() * 2)::int;
            SELECT price INTO pr FROM price_list WHERE product_id = p;
            INSERT INTO orders.order_items (order_id, order_created_at, product_id, quantity, unit_price_cents)
            VALUES (o_id, o_ts, p, q, pr);
            total := total + q * pr;
        END LOOP;

        st := CASE WHEN total > 20000 THEN 'PAYMENT_FAILED'
                   WHEN o_ts < now() - interval '3 days' THEN 'DELIVERED'
                   WHEN random() < 0.5 THEN 'PREPARING' ELSE 'PAID' END;
        UPDATE orders.orders SET total_cents = total, status = st,
               failure_reason = CASE WHEN st = 'PAYMENT_FAILED' THEN 'AMOUNT_LIMIT_EXCEEDED' END
         WHERE id = o_id AND created_at = o_ts;

        INSERT INTO payments.payments (order_id, amount_cents, status, reason, idempotency_key, created_at)
        VALUES (o_id, total, CASE WHEN st = 'PAYMENT_FAILED' THEN 'FAILED' ELSE 'SUCCEEDED' END,
                CASE WHEN st = 'PAYMENT_FAILED' THEN 'AMOUNT_LIMIT_EXCEEDED' END,
                'seed-' || o_id, o_ts);
    END LOOP;
END $$;

DROP TABLE price_list;
ANALYZE;
