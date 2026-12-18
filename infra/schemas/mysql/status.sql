-- PolyBench / MySQL — schema status report (read-only).

-- information_schema caches table statistics for 24 h by default; read them live.
SET SESSION information_schema_stats_expiry = 0;

SELECT meta_key, meta_value, DATE_FORMAT(updated_at, '%Y-%m-%d %H:%i:%s') AS updated_at_utc
FROM polybench_meta
ORDER BY meta_key;

SELECT
    t.table_name                                                   AS `table`,
    IF(t.create_options LIKE '%partitioned%', 'partitioned', 'heap') AS kind,
    (SELECT COUNT(*) FROM information_schema.partitions p
      WHERE p.table_schema = t.table_schema
        AND p.table_name   = t.table_name
        AND p.partition_name IS NOT NULL)                          AS partitions,
    t.table_rows                                                   AS est_rows,
    CONCAT(ROUND(t.data_length  / 1048576, 1), ' MB')              AS table_size,
    CONCAT(ROUND(t.index_length / 1048576, 1), ' MB')              AS index_size
FROM information_schema.tables t
WHERE t.table_schema = DATABASE()
  AND t.table_type = 'BASE TABLE'
ORDER BY t.table_name;

SELECT
    s.table_name                                                   AS `table`,
    s.index_name                                                   AS `index`,
    GROUP_CONCAT(CONCAT(s.column_name, IF(s.collation = 'D', ' DESC', ''))
                 ORDER BY s.seq_in_index SEPARATOR ', ')           AS columns
FROM information_schema.statistics s
WHERE s.table_schema = DATABASE()
GROUP BY s.table_name, s.index_name
ORDER BY s.table_name, s.index_name;
