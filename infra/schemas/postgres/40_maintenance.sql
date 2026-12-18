-- =============================================================================
-- PolyBench / PostgreSQL — post-load / post-migration maintenance.
-- Runs OUTSIDE a transaction block (VACUUM cannot run inside one).
-- =============================================================================
SET client_min_messages = warning;

-- Sets hint bits and the visibility map (so index-only scans are possible and the
-- first measured run doesn't pay for them) and refreshes planner statistics.
VACUUM (ANALYZE);

-- Autovacuum never analyzes a partitioned parent, so parent-level statistics,
-- which the planner uses for un-pruned plans, have to be collected explicitly.
ANALYZE orders;

-- Write dirty buffers out now, so the first measured run doesn't absorb the
-- checkpoint debt left by the load.
CHECKPOINT;
