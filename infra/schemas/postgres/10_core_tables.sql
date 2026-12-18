-- =============================================================================
-- PolyBench / PostgreSQL — profile-independent tables.
--
-- Rules shared by every engine and both profiles (see README "Schema design"):
--   * PRIMARY KEYS ONLY here: secondary indexes belong to a profile (30_indexes.*).
--   * No FOREIGN KEY constraints. InnoDB silently creates an index for every FK,
--     which would break the PK-only baseline on MySQL, and MySQL partitioned tables
--     cannot take part in FKs at all. The deterministic generator guarantees
--     referential integrity instead.
--   * Keys are BIGINTs allocated by the application (the loader and the bench
--     harness's global allocator), never by sequences, so all three engines
--     ingest the same key pattern.
--   * Money is integer cents and timestamps have millisecond precision, so every
--     value round-trips exactly through MongoDB's int64 and BSON Date types.
--   * Columns and CHECK constraints mirror the MongoDB $jsonSchema validators.
-- =============================================================================

CREATE TABLE polybench_meta (
    meta_key    VARCHAR(64)     NOT NULL,
    meta_value  TEXT            NOT NULL,
    updated_at  TIMESTAMPTZ(3)  NOT NULL DEFAULT now(),
    CONSTRAINT polybench_meta_pkey PRIMARY KEY (meta_key)
);

INSERT INTO polybench_meta (meta_key, meta_value) VALUES
    ('schema_version', '1'),
    ('schema_state',   'pre_load');

CREATE TABLE users (
    user_id       BIGINT          NOT NULL,
    email         VARCHAR(254)    NOT NULL,
    full_name     VARCHAR(120)    NOT NULL,
    country_code  CHAR(2)         NOT NULL,
    city          VARCHAR(80)     NOT NULL,
    tier          VARCHAR(16)     NOT NULL,
    created_at    TIMESTAMPTZ(3)  NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (user_id),
    CONSTRAINT users_tier_chk CHECK (tier IN ('standard', 'plus', 'premium'))
);

CREATE TABLE products (
    product_id    BIGINT          NOT NULL,
    sku           VARCHAR(24)     NOT NULL,
    name          VARCHAR(160)    NOT NULL,
    category      VARCHAR(48)     NOT NULL,
    brand         VARCHAR(48)     NOT NULL,
    price_cents   INTEGER         NOT NULL,
    stock         INTEGER         NOT NULL,
    attributes    JSONB           NOT NULL,
    description   TEXT            NOT NULL,
    created_at    TIMESTAMPTZ(3)  NOT NULL,
    updated_at    TIMESTAMPTZ(3)  NOT NULL,
    CONSTRAINT products_pkey PRIMARY KEY (product_id),
    CONSTRAINT products_price_chk CHECK (price_cents > 0),
    CONSTRAINT products_stock_chk CHECK (stock >= 0)
);

-- Composite natural key: an order's lines are clustered/contiguous under its
-- order_id, which is how a normalised schema serves "order with items" without
-- a secondary index. MongoDB embeds the same lines in the order document.
CREATE TABLE order_items (
    order_id          BIGINT    NOT NULL,
    line_no           SMALLINT  NOT NULL,
    product_id        BIGINT    NOT NULL,
    quantity          SMALLINT  NOT NULL,
    unit_price_cents  INTEGER   NOT NULL,
    CONSTRAINT order_items_pkey PRIMARY KEY (order_id, line_no),
    CONSTRAINT order_items_line_chk CHECK (line_no >= 1),
    CONSTRAINT order_items_qty_chk CHECK (quantity BETWEEN 1 AND 100),
    CONSTRAINT order_items_price_chk CHECK (unit_price_cents > 0)
);

CREATE TABLE inventory_ledger (
    ledger_id   BIGINT          NOT NULL,
    product_id  BIGINT          NOT NULL,
    order_id    BIGINT,
    delta       INTEGER         NOT NULL,
    reason      VARCHAR(16)     NOT NULL,
    created_at  TIMESTAMPTZ(3)  NOT NULL,
    CONSTRAINT inventory_ledger_pkey PRIMARY KEY (ledger_id),
    CONSTRAINT inventory_ledger_delta_chk CHECK (delta <> 0),
    CONSTRAINT inventory_ledger_reason_chk
        CHECK (reason IN ('initial', 'restock', 'sale', 'return', 'adjustment'))
);
