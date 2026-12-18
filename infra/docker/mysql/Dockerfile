# PolyBench MySQL image: the official image plus the PolyBench option file.
# Build context: infra/
ARG MYSQL_IMAGE=mysql:8.4
FROM ${MYSQL_IMAGE}

# The official image's /etc/my.cnf ends with `!includedir /etc/mysql/conf.d/`.
COPY config/mysql/my.cnf /etc/mysql/conf.d/polybench.cnf

# mysqld silently IGNORES world-writable option files, and bind mounts from
# Windows/macOS hosts look world-writable. So the file is baked in with mode 0644,
# and CRs are stripped in case of a Windows checkout without .gitattributes.
RUN set -eu; \
    f=/etc/mysql/conf.d/polybench.cnf; \
    tr -d '\r' < "$f" > "$f.tmp" && mv "$f.tmp" "$f"; \
    chmod 0644 "$f"
