-- =============================================================================
-- PolyBench / PostgreSQL — orders, BASELINE profile
-- One heap table, primary key on order_id only. With no secondary index, the W2
-- order-history query (user_id + status + created_at range) has to scan the table.
--
-- Column order is part of the contract: infra/scripts/schema.sh copies rows
-- between the profiles' orders tables with an explicit column list.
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
    CONSTRAINT orders_pkey PRIMARY KEY (order_id),
    CONSTRAINT orders_status_chk
        CHECK (status IN ('cart', 'pending', 'paid', 'shipped', 'delivered', 'cancelled', 'returned')),
    CONSTRAINT orders_payment_chk
        CHECK (payment_method IN ('none', 'card', 'paypal', 'apple_pay', 'gift_card', 'bank_transfer')),
    CONSTRAINT orders_item_count_chk CHECK (item_count >= 1),
    CONSTRAINT orders_total_chk CHECK (total_cents >= 0)
);

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('profile', 'baseline')
ON CONFLICT (meta_key) DO UPDATE SET meta_value = EXCLUDED.meta_value, updated_at = now();
