# PolyBench MongoDB image: the official image plus the PolyBench config, a keyfile-
# generating entrypoint wrapper and a replica-set-aware healthcheck.
# Build context: infra/
ARG MONGO_IMAGE=mongo:7.0
FROM ${MONGO_IMAGE}

COPY config/mongo/mongod.conf          /etc/mongo/mongod.conf
COPY docker/mongo/entrypoint.sh        /usr/local/bin/polybench-mongo-entrypoint
COPY docker/mongo/healthcheck.sh       /usr/local/bin/polybench-mongo-healthcheck
COPY docker/mongo/rs-health.js         /usr/local/share/polybench/rs-health.js

# Strip CRs (Windows checkouts), set modes, and turn off mongosh telemetry: by
# default mongosh calls a telemetry endpoint, and the healthcheck runs it every 5 s.
RUN set -eu; \
    for f in /etc/mongo/mongod.conf \
             /usr/local/bin/polybench-mongo-entrypoint \
             /usr/local/bin/polybench-mongo-healthcheck \
             /usr/local/share/polybench/rs-health.js; do \
        tr -d '\r' < "$f" > "$f.tmp" && mv "$f.tmp" "$f"; \
    done; \
    chmod 0644 /etc/mongo/mongod.conf /usr/local/share/polybench/rs-health.js; \
    chmod 0755 /usr/local/bin/polybench-mongo-entrypoint /usr/local/bin/polybench-mongo-healthcheck; \
    printf 'mongosh:\n  enableTelemetry: false\n' > /etc/mongosh.conf

ENTRYPOINT ["polybench-mongo-entrypoint"]
CMD ["mongod", "--config", "/etc/mongo/mongod.conf"]
