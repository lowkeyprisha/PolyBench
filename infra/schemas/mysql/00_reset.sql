-- =============================================================================
-- PolyBench / MySQL — drop every PolyBench object. DESTROYS DATA.
-- MySQL DDL auto-commits, so unlike PostgreSQL a reset is not atomic. That is
-- acceptable because a reset only ever runs right before a full reload.
-- =============================================================================
DROP TABLE IF EXISTS
    orders_migrating,
    orders,
    order_items,
    inventory_ledger,
    products,
    users,
    polybench_meta;
