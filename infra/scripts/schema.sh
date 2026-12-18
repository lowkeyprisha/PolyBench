#!/bin/sh
# =============================================================================
# PolyBench schema manager
#
# Applies and migrates the two physical-design profiles on all three engines with
# each engine's own CLI inside its container (psql, mysql, mongosh): DDL runs
# exactly as a DBA would run it, with no client-library translation in between.
#
#   schema.sh reset    <baseline|optimized>  drop everything; create tables and
#                                            partitions (the pre-load DDL)
#   schema.sh finalize                       build the active profile's secondary
#                                            indexes, refresh statistics, flush
#   schema.sh apply    <baseline|optimized>  reset + finalize (empty, query-ready)
#   schema.sh migrate  <baseline|optimized>  convert the loaded dataset in place
#   schema.sh status                         profile, tables, partitions, indexes
#
# The data generator (phase 2) runs: reset <profile> -> bulk load -> finalize.
# Indexes are built after the load because one sorted build is far cheaper than
# row-by-row maintenance. Each engine records its profile and state in
# polybench_meta, which every benchmark run reads back and stores with its results.
#
# ENGINES="postgres mysql mongo" restricts the engines touched.
# =============================================================================
# shellcheck disable=SC2016  # $VARS inside single quotes expand in the container, by design
set -eu

# shellcheck source=lib.sh
. "$(dirname -- "$0")/lib.sh"

# Column list used when copying orders between the profile layouts. It must match
# the column order of every 20_orders.<profile>.sql file, on both SQL engines.
ORDER_COLS='order_id, user_id, status, currency, payment_method, item_count, total_cents, ship_city, ship_postal_code, ship_country, created_at, updated_at'

usage() {
    cat >&2 <<'EOF'
usage: schema.sh <action> [profile]

  reset    <baseline|optimized>   drop all PolyBench objects; create tables/partitions
  finalize                        build the active profile's indexes, ANALYZE, flush
  apply    <baseline|optimized>   reset + finalize: an empty, query-ready schema
  migrate  <baseline|optimized>   convert the loaded dataset in place (no reload)
  status                          active profile, tables, partitions, indexes, sizes

environment: ENGINES="postgres mysql mongo" restricts the engines touched
EOF
    exit 2
}

check_profile() {
    case ${1:-} in
        baseline | optimized) ;;
        *) die "profile must be 'baseline' or 'optimized' (got '${1:-}')" ;;
    esac
}

# -----------------------------------------------------------------------------
# PostgreSQL: psql over the container's unix socket (local connections are trusted)
# -----------------------------------------------------------------------------
PG_DIR=/schemas/postgres

pg_psql() {
    compose exec -T postgres sh -c \
        'exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}

pg_scalar() { pg_psql -At -c "$1"; }

# Prints a polybench_meta value, or nothing if the schema does not exist yet.
pg_meta() { pg_scalar "SELECT meta_value FROM polybench_meta WHERE meta_key = '$1'" 2>/dev/null || true; }

pg_reset() {
    # One transaction: a failed reset leaves the previous schema untouched.
    pg_psql -1 -f "$PG_DIR/00_reset.sql" -f "$PG_DIR/10_core_tables.sql" -f "$PG_DIR/20_orders.$1.sql"
}

pg_finalize() {
    _profile=$(pg_meta profile)
    [ -n "$_profile" ] || die "postgres: no PolyBench schema found: run 'make schema' first"
    pg_psql -1 -f "$PG_DIR/30_indexes.$_profile.sql"
    pg_psql -f "$PG_DIR/40_maintenance.sql"
}

pg_migrate() {
    _target=$1
    _current=$(pg_meta profile)
    [ -n "$_current" ] || die "postgres: no PolyBench schema found: run 'make schema' first"
    if [ "$_current" = "$_target" ]; then
        log "postgres: already on profile=$_target; nothing to do"
        return 0
    fi
    [ "$(pg_scalar "SELECT to_regclass('orders_migrating') IS NULL")" = t ] \
        || die "postgres: a table named orders_migrating already exists; inspect it and drop it before migrating"

    log "postgres: $_current -> $_target in one transaction (orders copied into the $_target layout)"
    # Renaming the old table frees the name "orders"; its PK index name is global
    # to the schema, so that is renamed too. The row-count assertion runs before
    # the DROP, and any failure rolls the whole migration back.
    pg_psql -1 \
        -c 'ALTER TABLE orders RENAME TO orders_migrating' \
        -c 'ALTER INDEX orders_pkey RENAME TO orders_migrating_pkey' \
        -f "$PG_DIR/20_orders.$_target.sql" \
        -c "INSERT INTO orders ($ORDER_COLS) SELECT $ORDER_COLS FROM orders_migrating" \
        -c 'DO $$ BEGIN
                IF (SELECT count(*) FROM orders) <> (SELECT count(*) FROM orders_migrating) THEN
                    RAISE EXCEPTION $m$orders row count differs after copy$m$;
                END IF;
            END $$' \
        -c 'DROP TABLE orders_migrating' \
        -f "$PG_DIR/30_indexes.$_target.sql"
    pg_psql -f "$PG_DIR/40_maintenance.sql"
}

pg_status() {
    if [ -z "$(pg_meta profile)" ]; then
        log "postgres: no PolyBench schema"
        return 0
    fi
    pg_psql -f "$PG_DIR/status.sql"
}

# -----------------------------------------------------------------------------
# MySQL: mysql CLI as root. Credentials go in a 0600 option file inside the
# container: -p on the command line shows up in `ps` (and draws a warning), and
# MYSQL_PWD is deprecated.
# -----------------------------------------------------------------------------
MY_DIR=/schemas/mysql
MY_PRELUDE='umask 077; printf "[client]\nuser=root\npassword=\"%s\"\n" "$MYSQL_ROOT_PASSWORD" > /tmp/.polybench-root.cnf'
MY_CLI='mysql --defaults-extra-file=/tmp/.polybench-root.cnf --default-character-set=utf8mb4'

# my_file <file under schemas/mysql> [extra mysql options...]
my_file() {
    _file=$1
    shift
    compose exec -T mysql sh -c \
        "$MY_PRELUDE"'; f=$1; shift; exec '"$MY_CLI"' "$@" "$MYSQL_DATABASE" < "$f"' sh "$MY_DIR/$_file" "$@"
}

# my_exec <sql> [extra mysql options...]
my_exec() {
    _sql=$1
    shift
    compose exec -T mysql sh -c \
        "$MY_PRELUDE"'; q=$1; shift; exec '"$MY_CLI"' "$@" -e "$q" "$MYSQL_DATABASE"' sh "$_sql" "$@"
}

my_scalar() { my_exec "$1" --batch --skip-column-names; }

my_meta() { my_scalar "SELECT meta_value FROM polybench_meta WHERE meta_key = '$1'" 2>/dev/null || true; }

my_reset() {
    my_file 00_reset.sql
    my_file 10_core_tables.sql
    my_file "20_orders.$1.sql"
}

my_finalize() {
    _profile=$(my_meta profile)
    [ -n "$_profile" ] || die "mysql: no PolyBench schema found: run 'make schema' first"
    my_file "30_indexes.$_profile.sql"
    my_file 40_maintenance.sql >/dev/null # ANALYZE TABLE prints one status row per table
}

my_migrate() {
    _target=$1
    _current=$(my_meta profile)
    [ -n "$_current" ] || die "mysql: no PolyBench schema found: run 'make schema' first"
    if [ "$_current" = "$_target" ]; then
        log "mysql: already on profile=$_target; nothing to do"
        return 0
    fi
    _leftover=$(my_scalar "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'orders_migrating'")
    [ "$_leftover" = 0 ] || die "mysql: orders_migrating exists (left by an interrupted migration?) and may hold the original rows; inspect it before retrying"

    # MySQL DDL auto-commits, so instead of one transaction the steps are guarded:
    # any failure puts the original table back before exiting. The copy runs with
    # sql_log_bin=0 because migration is maintenance, not measured work, and would
    # otherwise write every row to the binlog a second time.
    log "mysql: $_current -> $_target (orders copied into the $_target layout)"
    my_exec 'RENAME TABLE orders TO orders_migrating'
    if my_file "20_orders.$_target.sql" &&
        my_exec "INSERT INTO orders ($ORDER_COLS) SELECT $ORDER_COLS FROM orders_migrating" \
            --init-command='SET SESSION sql_log_bin = 0' &&
        [ "$(my_scalar 'SELECT COUNT(*) FROM orders')" = "$(my_scalar 'SELECT COUNT(*) FROM orders_migrating')" ]; then
        my_exec 'DROP TABLE orders_migrating'
    else
        log "mysql: migration failed; restoring the original orders table"
        my_exec "DROP TABLE IF EXISTS orders;
                 RENAME TABLE orders_migrating TO orders;
                 INSERT INTO polybench_meta (meta_key, meta_value) VALUES ('profile', '$_current') AS new
                 ON DUPLICATE KEY UPDATE meta_value = new.meta_value"
        die "mysql: migration to $_target rolled back; orders is unchanged (profile=$_current)"
    fi
    my_file "30_indexes.$_target.sql"
    my_file 40_maintenance.sql >/dev/null
}

my_status() {
    if [ -z "$(my_meta profile)" ]; then
        log "mysql: no PolyBench schema"
        return 0
    fi
    my_file status.sql --table
}

# -----------------------------------------------------------------------------
# MongoDB: mongosh runs schemas/mongo/schema.js, which owns all the logic
# -----------------------------------------------------------------------------
mg_js() {
    compose exec -T -e PB_ACTION="$1" -e PB_PROFILE="${2:-}" mongo sh -c \
        'exec mongosh --quiet --norc "mongodb://127.0.0.1:27017/admin?directConnection=true&serverSelectionTimeoutMS=5000" \
            -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin \
            /schemas/mongo/schema.js'
}

mg_reset() { mg_js reset "$1"; }
mg_finalize() { mg_js finalize; }
mg_migrate() { mg_js migrate "$1"; }
mg_status() { mg_js status; }

# -----------------------------------------------------------------------------
# dispatch
# -----------------------------------------------------------------------------
run_engine() { # run_engine <engine> <action> [profile]
    _engine=$1
    _action=$2
    _arg=${3:-}
    case $_engine in
        postgres) _prefix=pg ;;
        mysql) _prefix=my ;;
        mongo) _prefix=mg ;;
    esac
    require_healthy "$_engine"
    if [ "$_action" = status ]; then
        printf '\n===== %s =====\n' "$_engine"
        "${_prefix}_status"
        return 0
    fi
    _t0=$(date +%s)
    log "$_engine: $_action${_arg:+ $_arg} ..."
    "${_prefix}_${_action}" "$_arg"
    log "$_engine: $_action done in $(($(date +%s) - _t0))s"
}

action=${1:-}
profile=${2:-}
case $action in
    reset | apply | migrate) check_profile "$profile" ;;
    finalize | status)
        [ -z "$profile" ] || die "'$action' takes no profile: it uses the profile recorded by each engine"
        ;;
    '' | -h | --help | help) usage ;;
    *) die "unknown action '$action' (see: schema.sh --help)" ;;
esac

for engine in $PB_ENGINES; do
    if [ "$action" = apply ]; then
        run_engine "$engine" reset "$profile"
        run_engine "$engine" finalize
    else
        run_engine "$engine" "$action" "$profile"
    fi
done

[ "$action" = status ] || ok "schema $action${profile:+ $profile} complete on: $PB_ENGINES"
