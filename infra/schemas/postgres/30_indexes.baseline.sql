-- =============================================================================
-- PolyBench / PostgreSQL — post-load physical design, BASELINE profile
-- Primary keys only. When migrating down from the optimized profile, drop its
-- secondary indexes. orders is always rebuilt from its profile DDL, so it can
-- never carry a stale index; only tables shared by both profiles are listed here.
-- =============================================================================
SET client_min_messages = warning;

DROP INDEX IF EXISTS idx_ledger_product_created;

INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('schema_state', 'ready')
ON CONFLICT (meta_key) DO UPDATE SET meta_value = EXCLUDED.meta_value, updated_at = now();
