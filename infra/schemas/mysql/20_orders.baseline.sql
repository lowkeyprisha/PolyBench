-- =============================================================================
-- PolyBench / MySQL — orders, BASELINE profile
-- One InnoDB table clustered on order_id; no secondary index.
-- Column order must match 20_orders.optimized.sql (rows are copied between them).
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
    PRIMARY KEY (order_id),
    CHECK (status IN ('cart', 'pending', 'paid', 'shipped', 'delivered', 'cancelled', 'returned')),
    CHECK (payment_method IN ('none', 'card', 'paypal', 'apple_pay', 'gift_card', 'bank_transfer')),
    CHECK (item_count >= 1),
    CHECK (total_cents >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('profile', 'baseline') AS new
ON DUPLICATE KEY UPDATE meta_value = new.meta_value;
