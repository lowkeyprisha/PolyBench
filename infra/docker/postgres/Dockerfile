# PolyBench PostgreSQL image: the official image plus the PolyBench tuning file.
# Build context: infra/
ARG PG_IMAGE=postgres:16-bookworm
FROM ${PG_IMAGE}

COPY config/postgres/postgresql.conf /etc/postgresql/postgresql.conf

# Strip CRs in case the file was checked out on Windows without .gitattributes.
RUN set -eu; \
    f=/etc/postgresql/postgresql.conf; \
    tr -d '\r' < "$f" > "$f.tmp" && mv "$f.tmp" "$f"; \
    chmod 0644 "$f"
