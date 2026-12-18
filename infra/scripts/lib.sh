# shellcheck shell=sh
# =============================================================================
# Shared helpers for PolyBench infra scripts. Source this from a script that lives
# in infra/scripts/. It changes the working directory to infra/, so every host
# path below is relative.
# =============================================================================

PB_SCRIPTS_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
PB_INFRA_DIR=$(dirname -- "$PB_SCRIPTS_DIR")
cd "$PB_INFRA_DIR" || exit 1

# Git Bash/MSYS rewrites absolute POSIX paths it passes to native Windows programs
# (/schemas/x.sql -> C:/Program Files/Git/schemas/x.sql). Container-side paths must
# reach `docker` untouched, so conversion is disabled; host paths here are relative.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL='*'

PB_ENV_FILE=../.env

compose() {
    if [ -f "$PB_ENV_FILE" ]; then
        docker compose -f docker-compose.yml --env-file "$PB_ENV_FILE" "$@"
    else
        docker compose -f docker-compose.yml "$@"
    fi
}

if [ -t 2 ]; then
    PB_C_INFO='\033[1;36m' PB_C_OK='\033[1;32m' PB_C_ERR='\033[1;31m' PB_C_OFF='\033[0m'
else
    PB_C_INFO='' PB_C_OK='' PB_C_ERR='' PB_C_OFF=''
fi

log() { printf '%b[polybench]%b %s\n' "$PB_C_INFO" "$PB_C_OFF" "$*" >&2; }
ok()  { printf '%b[polybench]%b %s\n' "$PB_C_OK" "$PB_C_OFF" "$*" >&2; }
die() { printf '%b[polybench] ERROR:%b %s\n' "$PB_C_ERR" "$PB_C_OFF" "$*" >&2; exit 1; }

# ENGINES="postgres mysql" restricts a script to a subset of engines.
PB_ALL_ENGINES='postgres mysql mongo'
PB_ENGINES=${ENGINES:-$PB_ALL_ENGINES}
for _pb_engine in $PB_ENGINES; do
    case $_pb_engine in
        postgres | mysql | mongo) ;;
        *) die "unknown engine '$_pb_engine' (expected a subset of: $PB_ALL_ENGINES)" ;;
    esac
done

# Fails unless the service's container exists and its healthcheck reports healthy.
require_healthy() {
    _pb_cid=$(compose ps -q "$1" 2>/dev/null || true)
    [ -n "$_pb_cid" ] || die "$1 is not running: start the stack with 'make up'"
    _pb_state=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$_pb_cid")
    [ "$_pb_state" = healthy ] || die "$1 is '$_pb_state', not healthy: see 'make logs SERVICE=$1'"
}
