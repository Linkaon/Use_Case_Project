-- =====================================================================
--  Market — un serveur PostgreSQL, un schéma + un rôle par service.
--  Un service ne voit QUE son schéma : pas de FK ni de jointure entre schémas.
--  Les liens product_id / order_id entre services sont vérifiés par le code.
-- =====================================================================

REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON DATABASE market FROM PUBLIC;
GRANT CONNECT ON DATABASE market TO orders_svc, inventory_svc, payments_svc, auth_svc, analytics_svc, lake_reader;

-- ---------------------------------------------------------------------
--  Schéma orders — service Commandes
-- ---------------------------------------------------------------------
CREATE SCHEMA orders;

CREATE TABLE orders.customers (
    id          serial PRIMARY KEY,
    name        text NOT NULL CHECK (length(trim(name)) > 0),
    email       text NOT NULL UNIQUE CHECK (email ~ '^[^@\s]+@[^@\s]+$'),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Table partitionnée par mois sur created_at (les grosses tables sont découpées).
-- La clé primaire doit contenir la clé de partition.
CREATE TABLE orders.orders (
    id              bigserial,
    customer_id     integer NOT NULL REFERENCES orders.customers(id),
    status          text NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING','PAID','PREPARING','PAYMENT_FAILED','DELIVERED','CANCELLED')),
    total_cents     integer NOT NULL CHECK (total_cents >= 0),
    failure_reason  text,
    -- canal de vente : boutique en ligne (clients réels), simulateur, back-office ou historique (données initiales)
    channel         text NOT NULL DEFAULT 'historique'
                    CHECK (channel IN ('boutique','simulateur','back-office','historique')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE orders.order_items (
    id                bigserial PRIMARY KEY,
    order_id          bigint NOT NULL,
    order_created_at  timestamptz NOT NULL,
    product_id        integer NOT NULL CHECK (product_id > 0),      -- référence applicative vers le catalogue
    quantity          integer NOT NULL CHECK (quantity > 0 AND quantity <= 100),
    unit_price_cents  integer NOT NULL CHECK (unit_price_cents >= 0),
    FOREIGN KEY (order_id, order_created_at) REFERENCES orders.orders(id, created_at) ON DELETE CASCADE,
    UNIQUE (order_id, product_id)
);

-- Idempotence de POST /v1/orders : la même clé renvoie la même commande.
CREATE TABLE orders.idempotency_keys (
    key               text PRIMARY KEY,
    order_id          bigint NOT NULL,
    order_created_at  timestamptz NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);

-- Crée la partition mensuelle qui contient la date d (appelée aussi par un cron mensuel).
CREATE OR REPLACE FUNCTION orders.ensure_month_partition(d date) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    start_d date := date_trunc('month', d)::date;
    end_d   date := (date_trunc('month', d) + interval '1 month')::date;
BEGIN
    EXECUTE format('CREATE TABLE IF NOT EXISTS orders.orders_%s PARTITION OF orders.orders FOR VALUES FROM (%L) TO (%L)',
                   to_char(start_d, 'YYYY_MM'), start_d, end_d);
END $$;

DO $$
BEGIN
    FOR i IN -12..3 LOOP
        PERFORM orders.ensure_month_partition((date_trunc('month', now()) + make_interval(months => i))::date);
    END LOOP;
END $$;
CREATE TABLE orders.orders_default PARTITION OF orders.orders DEFAULT;

-- Index (créés sur la table mère : propagés à chaque partition)
CREATE INDEX idx_orders_customer      ON orders.orders (customer_id);
CREATE INDEX idx_orders_status_date   ON orders.orders (status, created_at DESC);
CREATE INDEX idx_orders_created       ON orders.orders (created_at DESC);
CREATE INDEX idx_orders_channel_date  ON orders.orders (channel, created_at DESC);
CREATE INDEX idx_order_items_order    ON orders.order_items (order_id);
CREATE INDEX idx_order_items_product  ON orders.order_items (product_id);

-- ---------------------------------------------------------------------
--  Schéma inventory — service Stock
-- ---------------------------------------------------------------------
CREATE SCHEMA inventory;

CREATE TABLE inventory.warehouses (
    id              serial PRIMARY KEY,
    name            text NOT NULL UNIQUE,
    capacity_units  integer NOT NULL CHECK (capacity_units > 0)
);

CREATE TABLE inventory.stock (
    product_id           integer PRIMARY KEY CHECK (product_id > 0),   -- référence applicative vers le catalogue
    warehouse_id         integer NOT NULL REFERENCES inventory.warehouses(id),
    quantity             integer NOT NULL CHECK (quantity >= 0),        -- jamais de stock négatif
    low_stock_threshold  integer NOT NULL DEFAULT 10 CHECK (low_stock_threshold >= 0),
    updated_at           timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_stock_warehouse ON inventory.stock (warehouse_id);
-- Index partiel : la liste "bientôt en rupture" ne lit que les lignes concernées
CREATE INDEX idx_stock_low ON inventory.stock (quantity) WHERE quantity <= 20;

-- Réservations : idempotentes grâce à la clé (order_id, product_id)
CREATE TABLE inventory.reservations (
    order_id    bigint  NOT NULL,       -- référence applicative vers orders
    product_id  integer NOT NULL,
    quantity    integer NOT NULL CHECK (quantity > 0),
    status      text NOT NULL CHECK (status IN ('RESERVED','RELEASED')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, product_id)
);

-- ---------------------------------------------------------------------
--  Schéma payments — service Paiement
-- ---------------------------------------------------------------------
CREATE SCHEMA payments;

CREATE TABLE payments.payments (
    id               serial PRIMARY KEY,
    order_id         bigint NOT NULL UNIQUE,     -- référence applicative vers orders
    amount_cents     integer NOT NULL CHECK (amount_cents > 0),
    status           text NOT NULL CHECK (status IN ('SUCCEEDED','FAILED')),
    reason           text,
    idempotency_key  text NOT NULL UNIQUE,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_payments_created ON payments.payments (created_at DESC);

-- ---------------------------------------------------------------------
--  Schéma auth — service Auth (utilisateurs internes Market, RBAC)
-- ---------------------------------------------------------------------
CREATE SCHEMA auth;

CREATE TABLE auth.users (
    id             serial PRIMARY KEY,
    email          text NOT NULL UNIQUE,
    password_hash  text NOT NULL,              -- bcrypt, jamais le mot de passe en clair
    is_active      boolean NOT NULL DEFAULT true,
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE auth.roles (
    id           serial PRIMARY KEY,
    name         text NOT NULL UNIQUE,
    description  text
);

CREATE TABLE auth.user_roles (
    user_id  integer NOT NULL REFERENCES auth.users(id) ON DELETE CASCADE,
    role_id  integer NOT NULL REFERENCES auth.roles(id) ON DELETE CASCADE,
    PRIMARY KEY (user_id, role_id)
);

INSERT INTO auth.roles (name, description) VALUES
    ('admin',           'Responsable plateforme : tout lire / tout écrire, gérer les utilisateurs'),
    ('catalog_manager', 'Équipe catalogue : produits et prix, lecture des stocks'),
    ('analyst',         'Équipe BI / marketing : lecture seule'),
    ('logistics',       'Équipe logistique : commandes en lecture, stocks et entrepôts'),
    ('service_account', 'Compte technique d''un service : appels strictement nécessaires');

-- ---------------------------------------------------------------------
--  Schéma analytics — résultats du streaming Spark (lus par dashboard-api)
-- ---------------------------------------------------------------------
CREATE SCHEMA analytics;

CREATE TABLE analytics.orders_window (
    window_start     timestamptz PRIMARY KEY,
    window_end       timestamptz NOT NULL,
    orders_count     integer NOT NULL DEFAULT 0,
    paid_count       integer NOT NULL DEFAULT 0,
    revenue_cents    bigint  NOT NULL DEFAULT 0,
    failed_payments  integer NOT NULL DEFAULT 0,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE analytics.warehouse_fill (
    warehouse_id    integer NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    units           integer NOT NULL,
    capacity_units  integer NOT NULL,
    fill_rate       numeric(6,4) NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (warehouse_id, window_start)
);

-- alert_id est déterministe (ex. payment_failed-42) : rejouer un micro-batch ne crée pas de doublon
CREATE TABLE analytics.alerts (
    alert_id    text PRIMARY KEY,
    type        text NOT NULL CHECK (type IN ('low_stock','out_of_stock','payment_failed','order_spike','abandoned_cart','warehouse_saturation')),
    severity    text NOT NULL CHECK (severity IN ('info','warning','critical')),
    entity      text,
    message     text NOT NULL,
    value       numeric,
    event_time  timestamptz,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_alerts_created ON analytics.alerts (created_at DESC);

-- ---------------------------------------------------------------------
--  Droits : chaque rôle n'a que son schéma (principe du moindre droit).
--  Les rôles n'ont pas le droit de créer/modifier des tables (pas de DDL).
-- ---------------------------------------------------------------------
GRANT USAGE ON SCHEMA orders TO orders_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA orders TO orders_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA orders TO orders_svc;
ALTER ROLE orders_svc SET search_path = orders;

GRANT USAGE ON SCHEMA inventory TO inventory_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA inventory TO inventory_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA inventory TO inventory_svc;
ALTER ROLE inventory_svc SET search_path = inventory;

GRANT USAGE ON SCHEMA payments TO payments_svc;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA payments TO payments_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA payments TO payments_svc;
ALTER ROLE payments_svc SET search_path = payments;

GRANT USAGE ON SCHEMA auth TO auth_svc;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA auth TO auth_svc;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA auth TO auth_svc;
ALTER ROLE auth_svc SET search_path = auth;

GRANT USAGE ON SCHEMA analytics TO analytics_svc;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA analytics TO analytics_svc;
ALTER ROLE analytics_svc SET search_path = analytics;

-- Extraction batch vers le data lake : lecture seule, jamais le schéma auth.
GRANT USAGE ON SCHEMA orders, inventory, payments TO lake_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA orders, inventory, payments TO lake_reader;
ALTER ROLE lake_reader SET default_transaction_read_only = on;
