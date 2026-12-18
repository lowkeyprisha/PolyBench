#!/bin/sh
# PolyBench mongo entrypoint wrapper.
#
# Authorization plus a replica set requires a keyfile for internal authentication.
# A keyfile bind-mounted from a Windows/macOS host shows up as mode 0777, which
# mongod rejects, so one is generated inside the persistent config volume on first
# boot. Control then passes to the official entrypoint, which runs initdb (creates
# the root user without replSet/auth) and then starts the real mongod.
set -eu

KEYFILE=/data/configdb/keyfile

if [ ! -s "$KEYFILE" ]; then
    umask 077
    # 756 base64-alphabet characters: the maximum length mongod documents for a keyfile.
    tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 756 > "$KEYFILE"
    echo "polybench: generated replica-set keyfile at $KEYFILE"
fi
chown mongodb:mongodb "$KEYFILE"
chmod 0400 "$KEYFILE"

exec docker-entrypoint.sh "$@"
