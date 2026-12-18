# =============================================================================
# PolyBench — one-command workflows
#
# Requires Docker Engine 24+ (or Docker Desktop) with Compose v2.20+, GNU make and
# a POSIX shell: Linux, macOS, WSL2 or Git Bash on Windows. Run from this folder.
# =============================================================================

.DEFAULT_GOAL := help

ENV_FILE ?= .env
# Recursively expanded on purpose: the env file is passed only once it exists,
# so `make up` can create it from .env.example and use it in the same run.
COMPOSE = docker compose -f infra/docker-compose.yml $(if $(wildcard $(ENV_FILE)),--env-file $(ENV_FILE),)

PROFILE ?= baseline
ENGINES ?= postgres mysql mongo
SERVICE ?=
export ENGINES

# Git Bash/MSYS rewrites absolute POSIX arguments (/workspace/...) into Windows paths
# before they reach docker; container paths must pass through untouched.
export MSYS_NO_PATHCONV := 1
export MSYS2_ARG_CONV_EXCL := *

# ---- dataset (Phase 2) ---------------------------------------------------------
# SCALE    1.0 = 10M orders, 1M users, 100k products (0.001 .. 10)
# SEED     dataset seed: same SCALE + SEED = byte-identical data everywhere
# STREAMS  load connections per table
# WORKERS  generator processes (0 = from the CPU count)
# BATCH    rows per load transaction (approximate)
# DEEP     DEEP=1 also verifies stock/ledger and order/line invariants
# ARGS     extra datagen arguments
SCALE ?= 0.01
SEED ?= 42
STREAMS ?= 2
WORKERS ?= 0
BATCH ?= 50000
DEEP ?=
ARGS ?=

# ---- benchmark (Phase 3) -------------------------------------------------------
# WORKLOADS    W1..W5 comma separated, or all
# CONCURRENCY  concurrent clients per run, comma separated
# CACHE        warm, cold, or warm,cold
# WARMUP       seconds of warmup before each warm run
# DURATION     measured seconds per run
# REPS         repetitions of the whole matrix
# BENCH_ARGS   extra `benchengine run` arguments (see `make bench-help`)
WORKLOADS ?= all
CONCURRENCY ?= 16,64,128
CACHE ?= warm
WARMUP ?= 30
DURATION ?= 60
REPS ?= 1
BENCH_ARGS ?=

# Python tooling runs in the tools container (no host Python needed). LOCAL=1 runs
# it with the host's Python (3.12+, tools/requirements.txt installed) against the
# published ports instead: PYTHON=python on Windows.
ifeq ($(LOCAL),1)
  ifeq ($(OS),Windows_NT)
    PATHSEP := ;
  else
    PATHSEP := :
  endif
  PYTHON ?= python3
  PY = PB_CONNECT=host PYTHONPATH="common/src$(PATHSEP)data-gen/src$(PATHSEP)bench-engine/src" $(PYTHON)
  PYTEST = cd data-gen && $(PYTHON) -m pytest -p no:cacheprovider && cd ../bench-engine && $(PYTHON) -m pytest -p no:cacheprovider
else
  PY = $(COMPOSE) run --rm --build -e ENGINES="$(ENGINES)" tools python
  PYTEST = $(COMPOSE) run --rm --build tools sh -c \
      'cd data-gen && python -m pytest -p no:cacheprovider && cd ../bench-engine && python -m pytest -p no:cacheprovider'
endif

BENCH = $(PY) -m benchengine run --workloads $(WORKLOADS) --concurrency $(CONCURRENCY) --cache $(CACHE) \
    --warmup $(WARMUP) --duration $(DURATION) --repetitions $(REPS)

.PHONY: help env up down restart ps logs config schema optimize baseline status verify-limits psql mysql mongosh nuke \
        tools seed verify-data fingerprint test bench bench-compare bench-quick bench-stop bench-help explain check \
        bench-index workloads

help: ## List the available targets
	@printf 'PolyBench targets (variables: PROFILE=baseline|optimized  ENGINES="postgres mysql mongo"  SERVICE=<name>)\n'
	@printf '                  (dataset:   SCALE=0.01  SEED=42  STREAMS=2  WORKERS=0  BATCH=50000  DEEP=1  LOCAL=1)\n'
	@printf '                  (benchmark: WORKLOADS=all  CONCURRENCY=16,64,128  CACHE=warm  WARMUP=30  DURATION=60  REPS=1)\n\n'
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

$(ENV_FILE):
	cp .env.example $(ENV_FILE)
	@echo "Created $(ENV_FILE) from .env.example"

env: $(ENV_FILE) ## Create .env from .env.example (keeps an existing .env)

up: $(ENV_FILE) ## Build the tuned images, start all three engines, wait until healthy
	$(COMPOSE) up -d --build --wait --wait-timeout 600
	@$(COMPOSE) ps

down: ## Stop the stack (volumes and data are kept)
	$(COMPOSE) down

restart: ## Restart the engines (empties their caches) and wait until healthy
	$(COMPOSE) restart $(SERVICE)
	$(COMPOSE) up -d --wait --wait-timeout 600

ps: ## Show container state and health
	$(COMPOSE) ps

logs: ## Follow logs (SERVICE=postgres|mysql|mongo to filter)
	$(COMPOSE) logs -f --tail=200 $(SERVICE)

config: ## Validate docker-compose.yml and print the fully interpolated model
	$(COMPOSE) config

schema: ## Create an empty, query-ready schema for PROFILE (DESTROYS DATA)
	sh infra/scripts/schema.sh apply $(PROFILE)

optimize: ## Convert the loaded dataset in place to the optimized profile
	sh infra/scripts/schema.sh migrate optimized

baseline: ## Convert the loaded dataset in place back to the PK-only baseline
	sh infra/scripts/schema.sh migrate baseline

status: ## Show the active profile, tables, partitions, indexes and sizes
	sh infra/scripts/schema.sh status

verify-limits: ## Prove identical cgroup limits and print the settings each engine runs with
	sh infra/scripts/verify-limits.sh

tools: ## Build the client tools image (generator, loaders, Docker CLI)
	$(COMPOSE) --profile tools build tools

seed: ## Reset PROFILE, bulk-load dataset SCALE/SEED, finalize, verify (DESTROYS DATA)
	$(PY) -m datagen seed --scale $(SCALE) --seed $(SEED) --profile $(PROFILE) --streams $(STREAMS) \
	    --workers $(WORKERS) --batch-rows $(BATCH) $(if $(DEEP),--deep,) $(ARGS)

verify-data: ## Check each engine's data against its dataset manifest (DEEP=1 adds invariant joins)
	$(PY) -m datagen verify $(if $(DEEP),--deep,)

fingerprint: ## Print the SHA-256 of every table of dataset SCALE/SEED (no database needed)
	$(PY) -m datagen fingerprint --scale $(SCALE) --seed $(SEED)

test: ## Run the data generator and benchmark engine test suites
	$(PYTEST)

bench: ## Benchmark the matrix WORKLOADS x CONCURRENCY x CACHE on ENGINES (current profile)
	$(BENCH) $(BENCH_ARGS)

bench-compare: ## W2 on the baseline, then the optimized profile (migrates the data in place)
	$(BENCH) --profiles baseline,optimized $(BENCH_ARGS)
bench-compare: WORKLOADS = W2

bench-quick: ## Smoke run: every workload once, 16 clients, 10 s warmup, 20 s measured
	$(PY) -m benchengine run --workloads all --concurrency 16 --cache warm --warmup 10 --duration 20 \
	    --cooldown 2 $(BENCH_ARGS)

bench-stop: ## Ask a running benchmark matrix to stop after the current second
	@mkdir -p results/live && touch results/live/cancel && echo "cancel requested (results/live/cancel)"

bench-help: ## All options of the benchmark runner
	$(PY) -m benchengine run --help

workloads: ## Print the operation mix of every workload
	$(PY) -m benchengine workloads

explain: ## Capture the query plans of WORKLOADS on ENGINES (current profile)
	$(PY) -m benchengine explain --workloads $(WORKLOADS)

check: ## Verify stock == ledger and order == lines invariants on ENGINES (after benchmarks)
	$(PY) -m benchengine check

bench-index: ## Rebuild results/index.sqlite from results/bench/*.json
	$(PY) -m benchengine index

psql: ## Open an interactive psql shell
	$(COMPOSE) exec postgres sh -c 'exec psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

mysql: ## Open an interactive mysql shell (root)
	$(COMPOSE) exec mysql sh -c 'exec mysql -uroot -p"$$MYSQL_ROOT_PASSWORD" "$$MYSQL_DATABASE"'

mongosh: ## Open an interactive mongosh shell (root)
	$(COMPOSE) exec mongo sh -c 'exec mongosh --norc -u "$$MONGO_INITDB_ROOT_USERNAME" -p "$$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin "$$MONGO_INITDB_DATABASE"'

nuke: ## Stop the stack AND delete every database volume (asks first)
	@printf 'This deletes all PolyBench database volumes. Type "nuke" to confirm: '; \
	    read answer; [ "$$answer" = nuke ] || { echo "Aborted."; exit 1; }
	$(COMPOSE) down -v --remove-orphans
