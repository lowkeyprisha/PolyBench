-- =============================================================================
-- PolyBench / MySQL — post-load / post-migration maintenance (runs as root).
-- =============================================================================

-- Refresh persistent InnoDB statistics for the optimizer.
ANALYZE TABLE users, products, orders, order_items, inventory_ledger;

-- A bulk load writes every row to the binary log too. No replica reads it, so
-- rotate to a fresh file and purge the rest to give the disk back before
-- measuring. Binary logging stays ON for the benchmark itself (durability parity).
FLUSH BINARY LOGS;
PURGE BINARY LOGS BEFORE NOW();
