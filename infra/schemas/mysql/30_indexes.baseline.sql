-- =============================================================================
-- PolyBench / MySQL — post-load physical design, BASELINE profile
-- Primary keys only. When migrating down from the optimized profile, drop its
-- secondary indexes on the tables both profiles share (orders is always rebuilt
-- from its profile DDL).
-- MySQL 8.4 has no DROP INDEX IF EXISTS, so each DDL is guarded through
-- information_schema and run as a prepared statement (DO 0 is the no-op branch).
-- =============================================================================

SET @ddl := IF(
    (SELECT COUNT(*) FROM information_schema.statistics
      WHERE table_schema = DATABASE()
        AND table_name   = 'inventory_ledger'
        AND index_name   = 'idx_ledger_product_created') > 0,
    'ALTER TABLE inventory_ledger DROP INDEX idx_ledger_product_created',
    'DO 0');
PREPARE pb_stmt FROM @ddl;
EXECUTE pb_stmt;
DEALLOCATE PREPARE pb_stmt;

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('schema_state', 'ready') AS new
ON DUPLICATE KEY UPDATE meta_value = new.meta_value;
