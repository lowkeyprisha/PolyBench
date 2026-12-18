-- =============================================================================
-- PolyBench / PostgreSQL — drop every PolyBench object. DESTROYS DATA.
-- Run by infra/scripts/schema.sh in one transaction with 10_core_tables.sql and
-- 20_orders.<profile>.sql (psql -1), so a failed reset leaves the old schema intact.
-- =============================================================================
SET client_min_messages = warning;

-- Telemetry: per-statement latency and buffer counters (preloaded in postgresql.conf).
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Dropping a partitioned parent drops its partitions.
DROP TABLE IF EXISTS
    orders_migrating,
    orders,
    order_items,
    inventory_ledger,
    products,
    users,
    polybench_meta
CASCADE;
