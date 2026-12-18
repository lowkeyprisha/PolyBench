-- =============================================================================
-- PolyBench / MySQL — profile-independent tables.
--
-- Mirrors infra/schemas/postgres/10_core_tables.sql column for column; the
-- design rules are documented there. MySQL-specific notes:
--   * DATETIME(3) stores UTC (the server runs with default-time-zone='+00:00').
--     TIMESTAMP would be 4 bytes cheaper but cannot be a RANGE COLUMNS partition key.
--   * CHECK constraints are left unnamed on purpose: MySQL constraint names are
--     schema-wide, and auto-generated <table>_chk_N names are renamed along with
--     the table by RENAME TABLE, which the profile migration relies on.
--   * Charset and collation are pinned per table, so the stored bytes don't
--     depend on server defaults.
-- =============================================================================

CREATE TABLE polybench_meta (
    meta_key    VARCHAR(64)  NOT NULL,
    meta_value  TEXT         NOT NULL,
    updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (meta_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

INSERT INTO polybench_meta (meta_key, meta_value) VALUES
    ('schema_version', '1'),
    ('schema_state',   'pre_load');

CREATE TABLE users (
    user_id       BIGINT        NOT NULL,
    email         VARCHAR(254)  NOT NULL,
    full_name     VARCHAR(120)  NOT NULL,
    country_code  CHAR(2)       NOT NULL,
    city          VARCHAR(80)   NOT NULL,
    tier          VARCHAR(16)   NOT NULL,
    created_at    DATETIME(3)   NOT NULL,
    PRIMARY KEY (user_id),
    CHECK (tier IN ('standard', 'plus', 'premium'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE products (
    product_id    BIGINT        NOT NULL,
    sku           VARCHAR(24)   NOT NULL,
    name          VARCHAR(160)  NOT NULL,
    category      VARCHAR(48)   NOT NULL,
    brand         VARCHAR(48)   NOT NULL,
    price_cents   INT           NOT NULL,
    stock         INT           NOT NULL,
    attributes    JSON          NOT NULL,
    description   TEXT          NOT NULL,
    created_at    DATETIME(3)   NOT NULL,
    updated_at    DATETIME(3)   NOT NULL,
    PRIMARY KEY (product_id),
    CHECK (price_cents > 0),
    CHECK (stock >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

-- Composite natural key: InnoDB clusters an order's lines physically under its
-- order_id, so "order with items" is a single clustered range read.
CREATE TABLE order_items (
    order_id          BIGINT    NOT NULL,
    line_no           SMALLINT  NOT NULL,
    product_id        BIGINT    NOT NULL,
    quantity          SMALLINT  NOT NULL,
    unit_price_cents  INT       NOT NULL,
    PRIMARY KEY (order_id, line_no),
    CHECK (line_no >= 1),
    CHECK (quantity BETWEEN 1 AND 100),
    CHECK (unit_price_cents > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE inventory_ledger (
    ledger_id   BIGINT        NOT NULL,
    product_id  BIGINT        NOT NULL,
    order_id    BIGINT        NULL,
    delta       INT           NOT NULL,
    reason      VARCHAR(16)   NOT NULL,
    created_at  DATETIME(3)   NOT NULL,
    PRIMARY KEY (ledger_id),
    CHECK (delta <> 0),
    CHECK (reason IN ('initial', 'restock', 'sale', 'return', 'adjustment'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
