#!/bin/sh
# Docker healthcheck for the PolyBench MongoDB container. All logic is in rs-health.js.
# directConnection=true lets the shell talk to a member whose replica set has not
# been initiated yet; driver topology discovery would refuse it.
exec mongosh --quiet --norc \
    "mongodb://127.0.0.1:27017/admin?directConnection=true&serverSelectionTimeoutMS=3000" \
    --username "$MONGO_INITDB_ROOT_USERNAME" \
    --password "$MONGO_INITDB_ROOT_PASSWORD" \
    --authenticationDatabase admin \
    /usr/local/share/polybench/rs-health.js
