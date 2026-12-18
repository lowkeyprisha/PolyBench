-- =============================================================================
-- PolyBench / MySQL — post-load physical design, OPTIMIZED profile
-- Same indexes as PostgreSQL (see that file for the access path each serves).
-- InnoDB builds them with a sorted bulk build; on the partitioned orders table
-- each index is local (one B-tree per partition). Guarded so re-running is a no-op.
-- =============================================================================

-- W2 order history: equality (user_id, status), then sort/range (created_at DESC).
-- The implicit PK suffix (order_id, created_at) completes every leaf entry.
SET @ddl := IF(
    (SELECT COUNT(*) FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name   = 'orders'
        AND index_name   = 'idx_orders_user_status_created') = 0,
    'ALTER TABLE orders ADD INDEX idx_orders_user_status_created (user_id, status, created_at DESC)',
    'DO 0');
PREPARE pb_stmt FROM @ddl;
EXECUTE pb_stmt;
DEALLOCATE PREPARE pb_stmt;

-- W4 inventory audit: latest stock movements for a product.
SET @ddl := IF(
    (SELECT COUNT(*) FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name   = 'inventory_ledger'
        AND index_name   = 'idx_ledger_product_created') = 0,
    'ALTER TABLE inventory_ledger ADD INDEX idx_ledger_product_created (product_id, created_at DESC)',
    'DO 0');
PREPARE pb_stmt FROM @ddl;
EXECUTE pb_stmt;
DEALLOCATE PREPARE pb_stmt;

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('schema_state', 'ready') AS new
ON DUPLICATE KEY UPDATE meta_value = new.meta_value;
