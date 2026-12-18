-- PolyBench / PostgreSQL — schema status report (read-only).

SELECT meta_key, meta_value, to_char(updated_at, 'YYYY-MM-DD HH24:MI:SS') AS updated_at_utc
FROM polybench_meta
ORDER BY meta_key;

SELECT
    c.relname                                                     AS "table",
    CASE c.relkind WHEN 'p' THEN 'partitioned' ELSE 'heap' END    AS kind,
    (SELECT count(*) FROM pg_partition_tree(c.oid) t WHERE t.isleaf AND t.relid <> c.oid)
                                                                  AS partitions,
    (SELECT sum(greatest(x.reltuples, 0))::bigint
       FROM pg_partition_tree(c.oid) t JOIN pg_class x ON x.oid = t.relid)
                                                                  AS est_rows,
    pg_size_pretty((SELECT sum(pg_table_size(t.relid)) FROM pg_partition_tree(c.oid) t))
                                                                  AS table_size,
    pg_size_pretty((SELECT sum(pg_indexes_size(t.relid)) FROM pg_partition_tree(c.oid) t))
                                                                  AS index_size
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relkind IN ('r', 'p')
  AND NOT c.relispartition
ORDER BY c.relname;

-- Indexes on top-level tables only (a partitioned index stands for its per-partition children).
SELECT i.tablename AS "table", i.indexname AS index, regexp_replace(i.indexdef, '^.* USING ', '') AS definition
FROM pg_indexes i
JOIN pg_class c ON c.relname = i.tablename
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = i.schemaname
WHERE i.schemaname = 'public'
  AND NOT c.relispartition
ORDER BY i.tablename, i.indexname;
