-- =============================================================================
-- PolyBench / MySQL — orders, OPTIMIZED profile
--
-- RANGE COLUMNS partitioning on created_at: 24 monthly partitions covering the
-- dataset window [2024-01-01, 2026-01-01) plus p_history and p_future catch-alls,
-- the same 26-partition layout as PostgreSQL (see that file for the rationale).
--
-- MySQL requires every unique key (the PK included) of a partitioned table to
-- contain all partitioning columns, hence PRIMARY KEY (order_id, created_at).
-- InnoDB clusters each partition on that key. Secondary indexes on a partitioned
-- InnoDB table are always local (one B-tree per partition).
--
-- Column order must match 20_orders.baseline.sql (rows are copied between them).
-- =============================================================================

CREATE TABLE orders (
    order_id          BIGINT        NOT NULL,
    user_id           BIGINT        NOT NULL,
    status            VARCHAR(16)   NOT NULL,
    currency          CHAR(3)       NOT NULL,
    payment_method    VARCHAR(16)   NOT NULL,
    item_count        SMALLINT      NOT NULL,
    total_cents       BIGINT        NOT NULL,
    ship_city         VARCHAR(80)   NOT NULL,
    ship_postal_code  VARCHAR(12)   NOT NULL,
    ship_country      CHAR(2)       NOT NULL,
    created_at        DATETIME(3)   NOT NULL,
    updated_at        DATETIME(3)   NOT NULL,
    PRIMARY KEY (order_id, created_at),
    CHECK (status IN ('cart', 'pending', 'paid', 'shipped', 'delivered', 'cancelled', 'returned')),
    CHECK (payment_method IN ('none', 'card', 'paypal', 'apple_pay', 'gift_card', 'bank_transfer')),
    CHECK (item_count >= 1),
    CHECK (total_cents >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin
PARTITION BY RANGE COLUMNS (created_at) (
    PARTITION p_history VALUES LESS THAN ('2024-01-01 00:00:00'),
    PARTITION p2024_01  VALUES LESS THAN ('2024-02-01 00:00:00'),
    PARTITION p2024_02  VALUES LESS THAN ('2024-03-01 00:00:00'),
    PARTITION p2024_03  VALUES LESS THAN ('2024-04-01 00:00:00'),
    PARTITION p2024_04  VALUES LESS THAN ('2024-05-01 00:00:00'),
    PARTITION p2024_05  VALUES LESS THAN ('2024-06-01 00:00:00'),
    PARTITION p2024_06  VALUES LESS THAN ('2024-07-01 00:00:00'),
    PARTITION p2024_07  VALUES LESS THAN ('2024-08-01 00:00:00'),
    PARTITION p2024_08  VALUES LESS THAN ('2024-09-01 00:00:00'),
    PARTITION p2024_09  VALUES LESS THAN ('2024-10-01 00:00:00'),
    PARTITION p2024_10  VALUES LESS THAN ('2024-11-01 00:00:00'),
    PARTITION p2024_11  VALUES LESS THAN ('2024-12-01 00:00:00'),
    PARTITION p2024_12  VALUES LESS THAN ('2025-01-01 00:00:00'),
    PARTITION p2025_01  VALUES LESS THAN ('2025-02-01 00:00:00'),
    PARTITION p2025_02  VALUES LESS THAN ('2025-03-01 00:00:00'),
    PARTITION p2025_03  VALUES LESS THAN ('2025-04-01 00:00:00'),
    PARTITION p2025_04  VALUES LESS THAN ('2025-05-01 00:00:00'),
    PARTITION p2025_05  VALUES LESS THAN ('2025-06-01 00:00:00'),
    PARTITION p2025_06  VALUES LESS THAN ('2025-07-01 00:00:00'),
    PARTITION p2025_07  VALUES LESS THAN ('2025-08-01 00:00:00'),
    PARTITION p2025_08  VALUES LESS THAN ('2025-09-01 00:00:00'),
    PARTITION p2025_09  VALUES LESS THAN ('2025-10-01 00:00:00'),
    PARTITION p2025_10  VALUES LESS THAN ('2025-11-01 00:00:00'),
    PARTITION p2025_11  VALUES LESS THAN ('2025-12-01 00:00:00'),
    PARTITION p2025_12  VALUES LESS THAN ('2026-01-01 00:00:00'),
    PARTITION p_future  VALUES LESS THAN (MAXVALUE)
);

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('profile', 'optimized') AS new
ON DUPLICATE KEY UPDATE meta_value = new.meta_value;
