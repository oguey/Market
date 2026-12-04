-- Tables/colonnes ajoutées pour les microservices (saga + idempotence).
-- Exécuté avant 05_roles.sh, donc couvert par les GRANT de chaque service.

-- orders : une même requête (Idempotency-Key) ne crée qu'une seule commande
ALTER TABLE orders.orders ADD COLUMN IF NOT EXISTS idempotency_key text UNIQUE;
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders.orders (created_at DESC);

-- inventory : réservations de stock, une par commande (order_id = clé d'idempotence)
CREATE TABLE IF NOT EXISTS inventory.reservations (
    order_id    integer PRIMARY KEY,          -- réf. orders.orders (lien applicatif)
    status      text NOT NULL DEFAULT 'reserved'
                CHECK (status IN ('reserved', 'released', 'confirmed')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory.reservation_items (
    order_id      integer NOT NULL REFERENCES inventory.reservations (order_id) ON DELETE CASCADE,
    product_id    integer NOT NULL,           -- réf. MongoDB catalog (lien applicatif)
    warehouse_id  integer NOT NULL REFERENCES inventory.warehouses (id),
    quantity      integer NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, product_id, warehouse_id)
);

-- payments : un seul paiement par commande (idempotence)
DROP INDEX IF EXISTS payments.idx_payments_order_id;
CREATE UNIQUE INDEX IF NOT EXISTS uq_payments_order_id ON payments.payments (order_id);

-- analytics : couche de service du streaming (volet 4). Spark y écrit par UPSERT (idempotent : rejouer
-- un micro-lot réécrit les mêmes valeurs), le service dashboard la lit. Aucune donnée personnelle.

-- Commandes par fenêtre d'une minute et par statut (agrégats de Spark, la dernière valeur fait foi)
CREATE TABLE IF NOT EXISTS analytics.order_windows (
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    status        text NOT NULL,
    orders        integer NOT NULL CHECK (orders >= 0),
    amount_cents  bigint  NOT NULL CHECK (amount_cents >= 0),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, status)
);

-- Dernier état connu de chaque entrepôt (taux de remplissage calculé par le flux market.stock)
CREATE TABLE IF NOT EXISTS analytics.warehouse_fill (
    warehouse_id    integer PRIMARY KEY,
    warehouse_name  text,
    stored_units    integer NOT NULL CHECK (stored_units >= 0),
    capacity_units  integer NOT NULL CHECK (capacity_units > 0),
    fill_rate       numeric(6,4) NOT NULL,
    event_time      timestamptz NOT NULL,     -- heure de l'événement (source)
    updated_at      timestamptz NOT NULL DEFAULT now()  -- heure du calcul (sert à mesurer la latence)
);

-- Dernier stock connu de chaque produit, tous entrepôts confondus
CREATE TABLE IF NOT EXISTS analytics.product_stock (
    product_id     integer PRIMARY KEY,
    product_total  integer NOT NULL CHECK (product_total >= 0),
    event_time     timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- Alertes temps réel. Clé naturelle (type, objet, fenêtre) : une alerte rejouée n'est pas dupliquée.
CREATE TABLE IF NOT EXISTS analytics.alerts (
    alert_type    text NOT NULL CHECK (alert_type IN
                  ('payment_failure_spike', 'order_spike', 'low_stock', 'out_of_stock', 'warehouse_saturation')),
    entity        text NOT NULL,              -- 'orders', 'product:12', 'warehouse:1'
    window_start  timestamptz NOT NULL,
    value         numeric NOT NULL,
    threshold     numeric NOT NULL,
    detail        text,
    detected_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (alert_type, entity, window_start)
);
CREATE INDEX IF NOT EXISTS idx_alerts_detected_at ON analytics.alerts (detected_at DESC);
