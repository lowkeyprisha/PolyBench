-- =============================================================================
-- PolyBench / PostgreSQL — post-load physical design, OPTIMIZED profile
-- Built after the bulk load: one sorted build per index is far cheaper than
-- maintaining it row by row during ingestion. Every index serves a named access
-- path in the workload set; none is speculative.
-- =============================================================================
SET client_min_messages = warning;

-- W2 order history:
--   WHERE user_id = $1 AND status = $2 AND created_at >= $3 AND created_at < $4
--   ORDER BY created_at DESC LIMIT 20
-- Equality columns first, then the sort/range column in sort order, so the
-- index returns rows already ordered and the LIMIT stops the scan early.
-- On a partitioned parent this creates one local index per partition, and
-- pruning on created_at limits the probe to the partitions the range touches.
CREATE INDEX IF NOT EXISTS idx_orders_user_status_created
    ON orders (user_id, status, created_at DESC);

-- W4 inventory audit: latest stock movements for a product.
--   WHERE product_id = $1 ORDER BY created_at DESC LIMIT 10
CREATE INDEX IF NOT EXISTS idx_ledger_product_created
    ON inventory_ledger (product_id, created_at DESC);

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('schema_state', 'ready')
ON CONFLICT (meta_key) DO UPDATE SET meta_value = EXCLUDED.meta_value, updated_at = now();
