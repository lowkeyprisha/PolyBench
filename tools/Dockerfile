# syntax=docker/dockerfile:1
# =============================================================================
# PolyBench tools: the client side of every measurement (data generator, bulk
# loaders, benchmark engine). It joins the compose network and reaches the engines
# by service name, so no measurement depends on the host's Python or port mapping.
#
# The Docker CLI and Compose plugin let `datagen seed` run infra/scripts/schema.sh
# (reset / finalize) through the mounted Docker socket, exactly as `make schema`
# does on the host. Node.js runs one test: it evaluates the MongoDB validators in
# infra/schemas/mongo/schema.js against generated documents.
# =============================================================================
ARG PYTHON_IMAGE=python:3.13-slim-trixie
ARG DOCKER_CLI_IMAGE=docker:29-cli

FROM ${DOCKER_CLI_IMAGE} AS docker-cli

FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends git nodejs; \
    rm -rf /var/lib/apt/lists/*; \
    # The repository is bind-mounted and owned by the host user, not root.
    git config --system --add safe.directory /workspace

# Both binaries are statically linked in the official CLI image.
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose \
     /usr/local/libexec/docker/cli-plugins/docker-compose

COPY requirements.txt /tmp/requirements.txt
RUN set -eux; \
    pip install --only-binary=:all: -r /tmp/requirements.txt; \
    rm /tmp/requirements.txt; \
    docker --version; docker compose version; node --version; \
    python -c "import numpy, pyarrow, psycopg, pymysql, pymongo, docker; print('python deps ok')"

# Source is mounted at /workspace at run time, never baked: edits apply without a
# rebuild, and results/ is written straight into the repository.
ENV PB_REPO_ROOT=/workspace \
    PB_CONNECT=network \
    PYTHONPATH=/workspace/common/src:/workspace/data-gen/src:/workspace/bench-engine/src
WORKDIR /workspace

CMD ["python", "-m", "datagen", "--help"]
