-- =============================================================================
-- PolyBench / PostgreSQL — orders, OPTIMIZED profile
--
-- Declarative RANGE partitioning on created_at, one partition per calendar month
-- of the 24-month dataset window [2024-01-01, 2026-01-01), plus two catch-alls:
--   orders_p_history  (MINVALUE .. 2024-01-01)  defensive; the generator writes nothing here
--   orders_p_future   (2026-01-01 .. MAXVALUE)  rows written during benchmark runs
-- MySQL gets the identical 26-partition layout (VALUES LESS THAN ... MAXVALUE).
--
-- A partitioned table's PRIMARY KEY must contain the partition key, so the PK is
-- (order_id, created_at). This is a real cost of partitioning: a lookup by
-- order_id ALONE cannot be pruned and probes the PK index of all 26 partitions.
-- Access paths that know created_at (the harness samples (order_id, created_at)
-- key pairs, as a partition-aware application would) prune to one partition.
--
-- Column order must match 20_orders.baseline.sql (rows are copied between them).
-- =============================================================================

CREATE TABLE orders (
    order_id          BIGINT          NOT NULL,
    user_id           BIGINT          NOT NULL,
    status            VARCHAR(16)     NOT NULL,
    currency          CHAR(3)         NOT NULL,
    payment_method    VARCHAR(16)     NOT NULL,
    item_count        SMALLINT        NOT NULL,
    total_cents       BIGINT          NOT NULL,
    ship_city         VARCHAR(80)     NOT NULL,
    ship_postal_code  VARCHAR(12)     NOT NULL,
    ship_country      CHAR(2)         NOT NULL,
    created_at        TIMESTAMPTZ(3)  NOT NULL,
    updated_at        TIMESTAMPTZ(3)  NOT NULL,
    CONSTRAINT orders_pkey PRIMARY KEY (order_id, created_at),
    CONSTRAINT orders_status_chk
        CHECK (status IN ('cart', 'pending', 'paid', 'shipped', 'delivered', 'cancelled', 'returned')),
    CONSTRAINT orders_payment_chk
        CHECK (payment_method IN ('none', 'card', 'paypal', 'apple_pay', 'gift_card', 'bank_transfer')),
    CONSTRAINT orders_item_count_chk CHECK (item_count >= 1),
    CONSTRAINT orders_total_chk CHECK (total_cents >= 0)
) PARTITION BY RANGE (created_at);

CREATE TABLE orders_p_history PARTITION OF orders FOR VALUES FROM (MINVALUE) TO ('2024-01-01 00:00:00+00');
CREATE TABLE orders_p2024_01 PARTITION OF orders FOR VALUES FROM ('2024-01-01 00:00:00+00') TO ('2024-02-01 00:00:00+00');
CREATE TABLE orders_p2024_02 PARTITION OF orders FOR VALUES FROM ('2024-02-01 00:00:00+00') TO ('2024-03-01 00:00:00+00');
CREATE TABLE orders_p2024_03 PARTITION OF orders FOR VALUES FROM ('2024-03-01 00:00:00+00') TO ('2024-04-01 00:00:00+00');
CREATE TABLE orders_p2024_04 PARTITION OF orders FOR VALUES FROM ('2024-04-01 00:00:00+00') TO ('2024-05-01 00:00:00+00');
CREATE TABLE orders_p2024_05 PARTITION OF orders FOR VALUES FROM ('2024-05-01 00:00:00+00') TO ('2024-06-01 00:00:00+00');
CREATE TABLE orders_p2024_06 PARTITION OF orders FOR VALUES FROM ('2024-06-01 00:00:00+00') TO ('2024-07-01 00:00:00+00');
CREATE TABLE orders_p2024_07 PARTITION OF orders FOR VALUES FROM ('2024-07-01 00:00:00+00') TO ('2024-08-01 00:00:00+00');
CREATE TABLE orders_p2024_08 PARTITION OF orders FOR VALUES FROM ('2024-08-01 00:00:00+00') TO ('2024-09-01 00:00:00+00');
CREATE TABLE orders_p2024_09 PARTITION OF orders FOR VALUES FROM ('2024-09-01 00:00:00+00') TO ('2024-10-01 00:00:00+00');
CREATE TABLE orders_p2024_10 PARTITION OF orders FOR VALUES FROM ('2024-10-01 00:00:00+00') TO ('2024-11-01 00:00:00+00');
CREATE TABLE orders_p2024_11 PARTITION OF orders FOR VALUES FROM ('2024-11-01 00:00:00+00') TO ('2024-12-01 00:00:00+00');
CREATE TABLE orders_p2024_12 PARTITION OF orders FOR VALUES FROM ('2024-12-01 00:00:00+00') TO ('2025-01-01 00:00:00+00');
CREATE TABLE orders_p2025_01 PARTITION OF orders FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2025-02-01 00:00:00+00');
CREATE TABLE orders_p2025_02 PARTITION OF orders FOR VALUES FROM ('2025-02-01 00:00:00+00') TO ('2025-03-01 00:00:00+00');
CREATE TABLE orders_p2025_03 PARTITION OF orders FOR VALUES FROM ('2025-03-01 00:00:00+00') TO ('2025-04-01 00:00:00+00');
CREATE TABLE orders_p2025_04 PARTITION OF orders FOR VALUES FROM ('2025-04-01 00:00:00+00') TO ('2025-05-01 00:00:00+00');
CREATE TABLE orders_p2025_05 PARTITION OF orders FOR VALUES FROM ('2025-05-01 00:00:00+00') TO ('2025-06-01 00:00:00+00');
CREATE TABLE orders_p2025_06 PARTITION OF orders FOR VALUES FROM ('2025-06-01 00:00:00+00') TO ('2025-07-01 00:00:00+00');
CREATE TABLE orders_p2025_07 PARTITION OF orders FOR VALUES FROM ('2025-07-01 00:00:00+00') TO ('2025-08-01 00:00:00+00');
CREATE TABLE orders_p2025_08 PARTITION OF orders FOR VALUES FROM ('2025-08-01 00:00:00+00') TO ('2025-09-01 00:00:00+00');
CREATE TABLE orders_p2025_09 PARTITION OF orders FOR VALUES FROM ('2025-09-01 00:00:00+00') TO ('2025-10-01 00:00:00+00');
CREATE TABLE orders_p2025_10 PARTITION OF orders FOR VALUES FROM ('2025-10-01 00:00:00+00') TO ('2025-11-01 00:00:00+00');
CREATE TABLE orders_p2025_11 PARTITION OF orders FOR VALUES FROM ('2025-11-01 00:00:00+00') TO ('2025-12-01 00:00:00+00');
CREATE TABLE orders_p2025_12 PARTITION OF orders FOR VALUES FROM ('2025-12-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');
CREATE TABLE orders_p_future PARTITION OF orders FOR VALUES FROM ('2026-01-01 00:00:00+00') TO (MAXVALUE);

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('profile', 'optimized')
ON CONFLICT (meta_key) DO UPDATE SET meta_value = EXCLUDED.meta_value, updated_at = now();
