#!/bin/sh
# =============================================================================
# PolyBench resource-envelope verifier
#
# Proves that the three engines run inside identical resource envelopes as the
# KERNEL enforces them: the cgroup files are read from inside each container, not
# just the values compose was asked for. Then it prints the cache, durability and
# isolation settings each engine actually booted with.
# Exits non-zero if any engine's envelope differs from the others.
# =============================================================================
# shellcheck disable=SC2016  # $VARS inside single quotes expand in the container, by design
set -eu

# shellcheck source=lib.sh
. "$(dirname -- "$0")/lib.sh"

# cgroup v2 first, v1 as a fallback. Prints: "<quota>/<period> <mem> <swap> <pids> <nofile>"
# (v2 reports swap as memory.swap.max, which is 0 when memswap_limit == mem_limit;
#  v1 reports memory.memsw.limit_in_bytes, which then equals the memory limit).
CGROUP_PROBE='
if [ -f /sys/fs/cgroup/cpu.max ]; then
    read -r quota period < /sys/fs/cgroup/cpu.max
    mem=$(cat /sys/fs/cgroup/memory.max)
    swap=$(cat /sys/fs/cgroup/memory.swap.max 2>/dev/null || echo n/a)
    pids=$(cat /sys/fs/cgroup/pids.max 2>/dev/null || echo n/a)
else
    quota=$(cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us)
    period=$(cat /sys/fs/cgroup/cpu/cpu.cfs_period_us)
    mem=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes)
    swap=$(cat /sys/fs/cgroup/memory/memory.memsw.limit_in_bytes 2>/dev/null || echo n/a)
    pids=$(cat /sys/fs/cgroup/pids/pids.max 2>/dev/null || echo n/a)
fi
printf "%s/%s %s %s %s %s" "$quota" "$period" "$mem" "$swap" "$pids" "$(ulimit -n)"
'

gib() { awk -v b="$1" 'BEGIN { if (b ~ /^[0-9]+$/) printf "%.2fGiB", b / 1073741824; else printf "%s", b }'; }

printf '%-9s | %-7s %-9s %-9s %-8s | %-16s %-9s %-7s %-6s %-7s\n' \
    engine cpus memory memswap shm cgroup.cpu.max memory swap pids nofile
printf '%s\n' '----------+-------------------------------------+-------------------------------------------------'

reference=''
mismatch=0
for svc in postgres mysql mongo; do
    require_healthy "$svc"
    cid=$(compose ps -q "$svc")
    inspect=$(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}} {{.HostConfig.ShmSize}}' "$cid")
    kernel=$(compose exec -T "$svc" sh -c "$CGROUP_PROBE")

    read -r nano mem memswap shm <<EOF
$inspect
EOF
    read -r k_cpu k_mem k_swap k_pids k_nofile <<EOF
$kernel
EOF
    cpus=$(awk -v n="$nano" 'BEGIN { printf "%.2f", n / 1e9 }')
    printf '%-9s | %-7s %-9s %-9s %-8s | %-16s %-9s %-7s %-6s %-7s\n' \
        "$svc" "$cpus" "$(gib "$mem")" "$(gib "$memswap")" "$(gib "$shm")" \
        "$k_cpu" "$(gib "$k_mem")" "$(gib "$k_swap")" "$k_pids" "$k_nofile"

    signature="$inspect | $kernel"
    if [ -z "$reference" ]; then
        reference=$signature
    elif [ "$signature" != "$reference" ]; then
        mismatch=1
    fi
done

# --- effective engine settings -----------------------------------------------
PG_SETTINGS_SQL="SELECT string_agg(name || '=' || current_setting(name), '  ' ORDER BY ord)
    || '  collation=' || (SELECT datcollate FROM pg_database WHERE datname = current_database())
FROM unnest(ARRAY['server_version', 'shared_buffers', 'effective_cache_size', 'max_connections',
                  'synchronous_commit', 'fsync', 'full_page_writes', 'wal_level', 'data_checksums',
                  'default_transaction_isolation', 'jit']) WITH ORDINALITY AS t(name, ord)"

MY_SETTINGS_SQL="SELECT CONCAT_WS('  ',
    CONCAT('version=', @@version),
    CONCAT('innodb_buffer_pool_size=', ROUND(@@innodb_buffer_pool_size / 1048576), 'MB'),
    CONCAT('max_connections=', @@max_connections),
    CONCAT('innodb_flush_log_at_trx_commit=', @@innodb_flush_log_at_trx_commit),
    CONCAT('sync_binlog=', @@sync_binlog),
    CONCAT('log_bin=', IF(@@log_bin, 'ON', 'OFF')),
    CONCAT('innodb_doublewrite=', @@innodb_doublewrite),
    CONCAT('transaction_isolation=', @@transaction_isolation),
    CONCAT('collation_server=', @@collation_server),
    CONCAT('bp_dump_at_shutdown=', IF(@@innodb_buffer_pool_dump_at_shutdown, 'ON', 'OFF')),
    CONCAT('local_infile=', IF(@@local_infile, 'ON', 'OFF')))"

MG_SETTINGS_JS="const s = db.serverStatus(), h = db.hello();
const rw = db.adminCommand({ getDefaultRWConcern: 1 });
const opts = db.adminCommand({ getCmdLineOpts: 1 }).parsed;
print([
  'version=' + db.version(),
  'wiredtiger_cache=' + Math.round(s.wiredTiger.cache['maximum bytes configured'] / 1048576) + 'MB',
  'max_connections=' + opts.net.maxIncomingConnections,
  'replica_set=' + h.setName,
  'writable_primary=' + h.isWritablePrimary,
  'default_write_concern=' + JSON.stringify(rw.defaultWriteConcern || {}) + '/' + rw.defaultWriteConcernSource,
  'journal_on_majority=' + rs.conf().writeConcernMajorityJournalDefault,
].join('  '));"

printf '\nEffective engine settings\n'
printf '  postgres: %s\n' "$(compose exec -T postgres sh -c \
    'exec psql -X -At -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"' sh "$PG_SETTINGS_SQL")"
printf '  mysql:    %s\n' "$(compose exec -T mysql sh -c \
    'exec mysql -uroot -p"$MYSQL_ROOT_PASSWORD" --batch --skip-column-names -e "$1" 2>/dev/null' sh "$MY_SETTINGS_SQL")"
printf '  mongo:    %s\n' "$(compose exec -T mongo sh -c \
    'exec mongosh --quiet --norc "mongodb://127.0.0.1:27017/admin?directConnection=true" \
        -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin \
        --eval "$1"' sh "$MG_SETTINGS_JS")"
printf '\n'

if [ "$mismatch" -ne 0 ]; then
    die "resource envelopes DIFFER between engines: results would not be comparable"
fi
ok "all three engines run under identical kernel-enforced resource envelopes"
