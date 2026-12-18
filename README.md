# PolyBench

A reproducible SQL-vs-NoSQL benchmarking platform: **PostgreSQL 16**, **MySQL 8.4 LTS** and
**MongoDB 7**, each running inside an identical CPU/memory/swap envelope enforced by the
kernel's cgroups. It compares the engines on five e-commerce workload mixes, captures the full
latency distribution, container telemetry and query plans, and shows the results in an
analytics dashboard.

| Phase | Scope | Status |
|---|---|---|
| 1 | Monorepo, `Makefile`, `/infra`: Compose, tuned configs, baseline and optimized schemas, Mongo replica set | **done** |
| 2 | `/data-gen`: deterministic streaming generator, native bulk loaders, ingestion metrics, verification | **done** |
| 3 | `/bench-engine`: runner, W1–W5, Docker telemetry, `EXPLAIN` capture | **done** |
| 4 | `/api`: FastAPI results and live-run service | next |
| 5 | `/dashboard`: Angular + Chart.js UI and full reproduction guide | planned |

## Layout

```
polybench/
├── Makefile                      one-command workflows (make help)
├── .env.example                  resource envelope, cache sizing, images, credentials, ports
├── common/src/polybench_common/  settings, clients, schema metadata, result files, stall detector
├── data-gen/
│   ├── src/datagen/              generator (spec, hashing, timeline, model, plan, tables, encode),
│   │                             loaders/ (postgres, mysql, mongo), pipeline, seed, verify, cli
│   └── tests/                    determinism, invariants, schema contracts, verifier, pipeline
├── bench-engine/
│   ├── src/benchengine/          workloads, access (key sampling), client (closed loop, retries),
│   │                             worker (processes), runner, histogram, stats, telemetry, dockerctl,
│   │                             explain, prepare, live, index (SQLite), cli; stores/ (one per engine)
│   └── tests/                    histograms, CIs, mixes, sampler vs dataset, client state machine,
│                                 plan summaries, telemetry, result assembly, SQL/document contracts
├── tools/                        client image: Python 3.13 + pinned deps, Docker CLI (make seed runs here)
└── infra/
    ├── docker-compose.yml        3 engines, one x-db-common resource envelope; tools service (profile)
    ├── config/
    │   ├── postgres/postgresql.conf
    │   ├── mysql/my.cnf
    │   └── mongo/mongod.conf
    ├── docker/                   thin images that bake the configs in (+ mongo entrypoint/healthcheck)
    ├── schemas/
    │   ├── postgres/             00_reset → 10_core_tables → 20_orders.<profile> → 30_indexes.<profile> → 40_maintenance
    │   ├── mysql/                same file sequence, MySQL dialect
    │   └── mongo/schema.js       validators + per-profile indexes (run by mongosh)
    └── scripts/
        ├── schema.sh             reset | finalize | apply | migrate | status
        ├── verify-limits.sh      proves identical cgroup envelopes and prints effective settings
        └── lib.sh
```

`/api` and `/dashboard` arrive in phases 4–5. Benchmark output goes to `results/` (git-ignored).

## Prerequisites

- Docker Engine 24+ or Docker Desktop, with Compose v2.20+
- GNU make and a POSIX shell: Linux, macOS, WSL2, or Git Bash on Windows
  (`winget install ezwinports.make`)
- Host sizing: the three engines reserve 3 × (2 vCPU, 4 GiB). Use ≥ 8 vCPU / 16 GiB so the load
  generator never competes with the engine under test. On a smaller host, run one engine at a
  time (`docker compose -f infra/docker-compose.yml stop mysql mongo`).
- Nothing else: the generator, loaders and tests run in the `tools` container. To use a host
  Python instead (3.12+, `pip install -r tools/requirements.txt`), add `LOCAL=1` to a target.
- Keep the host awake during runs. PolyBench detects host stalls (sleep, VM pauses) and marks
  the affected measurements invalid rather than reporting them.

## Quick start

```sh
make up                          # build tuned images, start all three, wait for healthy
make verify-limits               # prove identical envelopes; show effective durability/cache settings
make seed SCALE=0.01             # reset (baseline), bulk-load 100k orders into every engine, finalize, verify
make status                      # profile, tables, partitions, indexes, sizes
make optimize                    # convert the loaded data in place to the optimized physical design
make baseline                    # ...and back
make bench-quick                 # every workload once, 16 clients, 20 s: checks the whole pipeline
make bench                       # the full matrix: W1–W5 x 16/64/128 clients x warm cache (~80 min)
make bench-compare               # W2 on baseline, then optimized (migrates in place), same matrix
```

`ENGINES="postgres mysql"` restricts any schema target to a subset of engines.

| Target | What it does |
|---|---|
| `make up` / `down` / `restart` | lifecycle (`restart` empties engine caches and waits for healthy) |
| `make seed SCALE=… SEED=… PROFILE=…` | reset, bulk-load, finalize and verify (**destroys data**); see [Dataset](#dataset-phase-2) |
| `make verify-data [DEEP=1]` | re-check each engine's data against the manifest of its recorded dataset |
| `make fingerprint SCALE=… SEED=…` | SHA-256 of every table's canonical CSV, no database needed |
| `make test` | generator and benchmark-engine test suites (in the tools container) |
| `make tools` | build the client tools image (`make seed` also builds it on first use) |
| `make schema PROFILE=…` | drop and recreate an empty schema (**destroys data**) |
| `make optimize` / `make baseline` | migrate the *loaded* dataset between profiles in place, without reloading |
| `make status` | report per engine |
| `make verify-limits` | cgroup envelope proof + effective engine settings; fails if envelopes differ |
| `make psql` / `mysql` / `mongosh` | interactive shells |
| `make logs SERVICE=…`, `make ps`, `make config` | diagnostics |
| `make bench WORKLOADS=… CONCURRENCY=… CACHE=… WARMUP=… DURATION=… REPS=…` | run a benchmark matrix; see [Benchmarks](#benchmarks-phase-3) |
| `make bench-compare` | W2 (or `WORKLOADS=…`) on the baseline profile, then on the optimized one |
| `make bench-quick` / `bench-stop` / `bench-help` | smoke run / stop a running matrix / every runner option |
| `make workloads` | print each workload's operation mix |
| `make explain` | capture the plans of `WORKLOADS` on the current profile, without a load test |
| `make check` | stock == Σ ledger and order totals == Σ lines on every engine (run after benchmarks) |
| `make bench-index` | rebuild `results/index.sqlite` from the result files |
| `make nuke` | delete all volumes (asks for confirmation) |

## Dataset (phase 2)

```sh
make seed                                           # SCALE=0.01 SEED=42 PROFILE=baseline, all engines
make seed SCALE=0.1 PROFILE=optimized ENGINES=postgres
make seed SCALE=1 STREAMS=4 DEEP=1                  # 10M orders; DEEP adds invariant joins to the check
make verify-data DEEP=1                             # any time later, e.g. after a benchmark run
make fingerprint SCALE=0.01 SEED=42                 # compare with the reference hashes below
```

### Size

`SCALE` sets the order count (10M × SCALE); users and products follow (1M and 100k × SCALE,
at least 1,000 each). Exact counts for `SEED=42`; line items and ledger rows vary slightly by seed:

| SCALE | users | products | orders | order_items | inventory_ledger | rows |
|---|---:|---:|---:|---:|---:|---:|
| 0.001 | 1,000 | 1,000 | 10,000 | 23,930 | 24,863 | 60,793 |
| 0.01 | 10,000 | 1,000 | 100,000 | 238,125 | 227,552 | 576,677 |
| 0.1 | 100,000 | 10,000 | 1,000,000 | 2,369,237 | 2,269,599 | 5,748,836 |
| 1 | 1,000,000 | 100,000 | 10,000,000 | 23,701,469 | 22,712,474 | 57,513,943 |

### What the data looks like

- **Time.** 24 months of orders, [2024-01-01, 2026-01-01), drawn from an intensity model: a
  growth trend (+60% across the window), weekday and hour-of-day curves, Black Friday → Cyber
  Monday (~2.5× a normal November day), a December run-up, a Christmas dip (~0.6×), a two-day
  July sale (~1.7×). Order ids follow time order, so every monthly partition is populated and
  late months are the busiest.
- **Power buyers.** Users and products are drawn from a Zipf–Mandelbrot distribution whose
  shape does not change with scale: the top 1% of users place ~35% of orders and the top 10%
  place ~67%. Product popularity has the same shape, permuted across the catalog so hot
  products are not adjacent ids. Customer tier correlates with activity.
- **Users.** 14 countries with localized names (UTF-8 accents, apostrophes that exercise CSV
  quoting), cities and postal formats. Emails use reserved domains only (`example.com`,
  `mail.example`, …; RFC 2606), so no real address is generated. Every user signs up before
  their first order.
- **Products.** 16 categories with invented brands, category price points, per-category JSON
  `attributes`, and generated descriptions.
- **Orders.** 1–8 lines (mean 2.37) of distinct products, quantities 1–5, discounts. Status
  follows age: old orders are delivered (some cancelled or returned), recent ones pending,
  paid or shipped; carts have payment method `none`. `total_cents` is exactly the sum of its lines.
- **Inventory ledger.** An opening balance per product, a sale row per line of every paid
  order, a return row per line of returned orders, restocks and stock-take adjustments.
  `products.stock` equals the sum of the product's ledger deltas, and no product's running
  balance ever goes negative: the invariant the W5 checkout transaction must preserve.

### Determinism

Every value is a pure function of `(seed, stream, index)`: a SplitMix64 hash, turned into
choices with integer arithmetic only (cumulative integer weights, integer Zipf tables, no
floating point in any generated decision). Output is therefore byte-identical on any machine,
OS or NumPy build, and independent of `BATCH`, `WORKERS` and `STREAMS`. The tests prove the
last part; `make fingerprint` checks the first against these reference hashes
(`SCALE=0.01 SEED=42`, dataset version 1):

```
users            650212746a2fc1b86e2bdf13bea1c8d35fdf61eb1e84ef9550bcc4803409eee4
products         c291d4b2388fb6b35f6aa08ad4c3d7ec6616c0d211dbdcfd04ab0689400cd02d
orders           2eaec5799d95505bc0b70cab1015f9193debf81c47774fe24cad09595a138e4c
order_items      ede171b245adf31ec0dc9113249edadc013a698fa66e3f3d2065e48d68a44e64
inventory_ledger 68fccd29fa02a041ddcb669b4dfce03b08ae89de132bbcb99bbfafd4733ec7eb
```

### How `make seed` works

For each engine in turn (never concurrently, so engines don't share the host's disk during a
measured load):

1. **Plan** (once, in parallel): a first pass over the order stream fixes user ids and signup
   dates, final stock, every ledger event, and a **manifest** of exact per-table aggregates.
2. **Reset** the schema to `PROFILE` with `schema.sh` (timed).
3. **Load** tables in dependency order: users, products, orders (with their lines), inventory
   ledger. `STREAMS` connections each load a contiguous key range in ascending order, so every
   index grows by in-order inserts, as in a sequential load. Generator processes run
   ahead of the streams, bounded by a small prefetch window, so client memory stays flat at
   any scale. Each chunk of about `BATCH` rows is one durable transaction on every engine:

   | Engine | Native bulk path | A chunk counts as loaded only if |
   |---|---|---|
   | PostgreSQL | `COPY … FROM STDIN (FORMAT csv)` | rows stored == rows sent |
   | MySQL | `LOAD DATA LOCAL INFILE` from a `/dev/shm` spool file | rows stored == rows sent **and zero warnings** (LOCAL loads demote errors such as truncation or duplicate keys to warnings) |
   | MongoDB | `insert_many(ordered=False)` of pre-encoded BSON, `w:"majority", j:true`, validators on | no `BulkWriteError` |

   Orders and their lines commit in the same transaction in SQL. In MongoDB the lines are the
   embedded `items` array.
4. **Self-check**: the aggregates of every row sent must equal the manifest.
5. **Finalize** with `schema.sh` (timed): build the profile's secondary indexes and refresh
   statistics (PostgreSQL also runs `VACUUM` and `CHECKPOINT`; MySQL rotates its binary logs).
6. **Verify**: one aggregate query per table (row counts, id and amount sums, status/tier/reason
   counts, timestamp bounds) compared with the manifest. `DEEP=1` also checks the stock/ledger
   and order/line invariants inside the database.
7. **Record** `results/ingest/<run_id>.json`, failed runs included.

### Ingestion metrics

Each result file holds, per engine and per table:

- `rows_per_s`, `logical_rows_per_s` and `mb_per_s`. Logical rows count MongoDB's embedded
  lines as rows, so compare **logical** rows across SQL and MongoDB.
- Chunk commit latency p50/p95/p99/max, a per-second rows timeline, and per-chunk records.
- `db_busy_fraction` vs `client_wait_fraction`. A phase where the streams waited on the generator
  more than 5% of the time is flagged `client_bound`: its throughput describes the client host,
  not the database. Raise `WORKERS` or lower `STREAMS`.
- `measurement_valid` and `host_stalls`. A watchdog thread detects host pauses longer than 1 s
  (sleep, VM suspension, swap storms) and invalidates the affected phases instead of charging
  the pause to the database.
- `time_to_ready_s` = reset + load + finalize: what it takes to get a query-ready dataset,
  including index builds.
- Context: server version, profile, dataset spec and fingerprint, resource envelope and images,
  client package versions, git commit.

### The tools container

`make seed`, `make verify-data`, `make fingerprint` and `make test` run in `polybench/tools`
(compose service `tools`, behind the `tools` profile, so `make up` doesn't start it). It joins
the compose network and reaches the engines by service name. It also mounts the repository at
`/workspace` (results land in `results/`, owned by the repository's owner) and the Docker socket,
which `seed` uses to run `schema.sh` exactly as `make schema` does. Mounting the Docker socket
gives the container full control of the Docker host, so treat `tools` as you would the
`docker` CLI itself.

## Benchmarks (phase 3)

```sh
make bench                                         # W1–W5 x 16,64,128 clients, warm, 30 s warmup + 60 s measured
make bench WORKLOADS=W1,W5 CONCURRENCY=64 CACHE=warm,cold REPS=3
make bench-compare                                 # W2: baseline, then optimized
make bench BENCH_ARGS="--profiles baseline,optimized --expect-profile optimized"   # any runner option
```

A matrix runs every (workload, concurrency, cache mode, repetition) cell on every engine in
`ENGINES`. Inside each cell the engines run back to back, and the engine that goes first rotates
from cell to cell, so slow drift of the host (heat, background load) doesn't always favour the
same engine. There is a 5 s cooldown between runs.

### Workloads

Each operation is a real request against the loaded dataset, with keys drawn from the same
distributions that generated the data. The full mixes are printed by `make workloads`.

| | Mix | Operations | What it shows |
|---|---|---|---|
| **W1** Read-heavy catalog | 95% read / 5% write | product page 60, order page (order + its lines) 25, user profile 10, price update 5 | single-entity fetches; MongoDB reads an order and its lines as one document, SQL joins `orders` and `order_items` |
| **W2** Order history | 80% read / 20% write | history 80: `user_id = ? AND status = ? AND created_at ∈ [3-month window) ORDER BY created_at DESC LIMIT 20`; new orders 10; status updates 10 | the query the optimized profile targets: a full scan on baseline, a composite index scan pruned to 3 monthly partitions on optimized |
| **W3** Balanced | 50% read / 50% write | product page 40, cart page 10, cart updates 30 (open a cart, add a line, submit), order status updates 20 | mixed point reads and small read-modify-write updates |
| **W4** Write-heavy ingestion | 20% read / 80% write | new orders (order + 1–8 lines in one transaction) 60, stock receipts (stock + ledger row) 20, order page 10, product page 10 | insert throughput, commit latency, index and log write amplification |
| **W5** ACID checkout | 100% transactional | decrement stock of every line (guarded by `stock >= qty`), insert the order and its lines, append one ledger row per line, all in one transaction | multi-statement/multi-document transactions under contention on popular products |

Key choices that keep the comparison honest:

- **Same skew as the data.** Products and users are drawn by the dataset's Zipf–Mandelbrot law
  (the top 1% of keys get ≈35% of requests). Order lookups favour the newest orders. Every key
  exists: a lookup that finds no row invalidates the run.
- **Partition keys come with the request.** Order lookups and updates carry `created_at`, as an
  application would when it holds the order (it is part of the PK on optimized), so the SQL engines
  prune to one partition. MongoDB uses `_id`.
- **Transactions are written as an application would write them.** PostgreSQL: `BEGIN … COMMIT`
  on one connection. MySQL: InnoDB transactions. MongoDB: a session with `startTransaction` and
  `w:"majority"`. Checkout touches products in ascending `product_id` order, so the engines don't
  deadlock on each other's lock order, and they do the same row work.
- **Conflicts are retried, then counted.** Deadlocks, serialization failures, lock-wait
  timeouts and MongoDB write conflicts are retried up to 5 attempts with jittered exponential
  backoff (1 ms × 2ⁿ, capped at 50 ms). The latency of an operation includes its retries. Every
  failed attempt is counted as an *event* (`deadlock_rate`, `conflict_rate`). An operation that
  still fails is an *error*. A checkout that finds too little stock is a business *abort*, not
  an error.
- **W5 starts with enough stock.** Before W5, every product is restocked to 1,000,000 units, with
  one `restock` ledger row each, so `stock == Σ ledger.delta` still holds and aborts measure
  contention rather than an empty warehouse.
- **New rows never collide.** Each client takes ids from its own stride above the highest id in
  the table at run start. New rows are stamped with the current time, which is after the dataset
  window, so on optimized they all land in `p_future`.

### How a run is measured

- **Closed loop.** `concurrency` clients each send the next operation as soon as the previous
  one returns. Each client has its own connection (MongoDB: one pool per worker process, sized to
  its clients). Clients are threads, 4 per worker process (`--threads-per-process`), so 128
  clients use 32 processes. All clients connect before the clock starts, then start on the same tick.
- **Phases.** Warm runs do a warmup (default 30 s) and then the measured window (default 60 s).
  Only operations that *complete* inside the window count. Throughput = successful operations /
  window length.
- **Latency.** Each operation is timed with a monotonic clock into a log-linear histogram (1 µs
  resolution, under 0.1% relative error, mergeable across clients and processes). Results report
  p50, p90, p95, p99, p99.9, max and mean, per operation and overall. The full histograms are
  kept in the result file.
- **Confidence intervals.** The window is cut into 10 batches (at least 2 s each). Throughput,
  p95 and p99 get a 95% Student-t confidence interval over the batch values. `steady_state.drift`
  compares the second half of the window with the first. Above 20% drift on a warm run, the run
  gets a warning to use a longer warmup.
- **Cold vs warm cache.** `CACHE=cold` stops the engine's container, drops the host kernel's page
  cache (`sync; echo 3 > /proc/sys/vm/drop_caches`, run in a short-lived **privileged** container
  built from the engine's own image), starts the engine, waits for it to be healthy and accept
  writes, and measures from the first request with no warmup. If the page-cache drop fails, the
  run is invalid: only the engine's own cache would have been cold. `--no-page-cache-drop` skips
  the drop on purpose. On Docker Desktop the drop applies to its Linux VM. Cold runs need the
  Docker daemon.

### Telemetry (every second)

| Source | Metrics |
|---|---|
| Docker stats API (per container) | CPU in cores and % (100% = one core), CFS throttling ratio, memory RSS (anon), usage minus reclaimable page cache, page cache, block I/O bytes/s |
| cgroup v2 `io.stat` (read in the container) | read/write IOPS. The Docker stats API has no I/O operation counts on cgroup v2. |
| PostgreSQL `pg_stat_database`, `pg_stat_wal` | buffer cache hit ratio, commits, rollbacks, rows read/written, WAL bytes, deadlocks, connections |
| MySQL `SHOW GLOBAL STATUS` | buffer pool hit ratio, commits, rollbacks, rows read/written, redo bytes, row-lock waits, connections, buffer pool data bytes |
| MongoDB `serverStatus` | WiredTiger cache hit ratio (pages requested vs read into cache), transactions committed/aborted, documents read/written, journal bytes, connections, cache bytes |

Each source is resampled to the run's per-second timeline, next to the clients' ops/s, errors and
p50/p95/p99 for that second, with the phase (warmup or measure) marked. The hit ratio of the
window is Σ misses / Σ requests, not a mean of per-second ratios. A source that fails becomes a
warning on the run. `--no-docker` runs without the daemon (no container metrics, warm runs only).

### Query plans

After each run's window, the workload's statements are explained once, with representative
parameters: the most popular product and user, the newest order, and the most popular user's
`delivered` orders in the last 3-month window. Plans are captured after measuring, so they
don't disturb it.

| Engine | Reads | Writes |
|---|---|---|
| PostgreSQL | `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` | `EXPLAIN (FORMAT JSON)` (not executed) |
| MySQL | `EXPLAIN ANALYZE` (tree) + `EXPLAIN FORMAT=JSON` | `EXPLAIN FORMAT=JSON` |
| MongoDB | `explain` with `executionStats` | `explain` with `queryPlanner` |

Every plan is stored raw, with a summary for side-by-side comparison: the access path (for
example `Limit → Sort → Seq Scan on orders` vs
`Limit → Append [3× Index Scan using <partition>_user_id_status_created_at_idx on orders_p2025_12, …]`),
scan types, indexes, partitions scanned and pruned, full-scan flag, rows examined vs returned,
execution time, and buffer hits/reads. `make explain` captures plans on their own.

### Results

```
results/
├── bench/<run_id>.json      one per run: everything below
├── matrix/<matrix_id>.json  the matrix: config, every run's status and headline numbers, integrity check
├── plans/<id>.json          `make explain`
├── index.sqlite             runs + run_ops tables, one row per run / per run and operation
├── live/status.json         progress of the running matrix (heartbeat each second); live/cancel stops it
└── .cache/                  key-model tables derived from the dataset spec
```

A run file holds the cell (engine, workload, profile *as read from the database*, concurrency,
cache mode, repetition), config, dataset spec and fingerprint, server version and settings,
container limits, summary (throughput, latency percentiles, errors and events by kind, retries,
aborts, batch-means CIs, steady state), per-operation statistics with histograms, the
per-second timeline, telemetry summary, client CPU use, host-stall report, plans, environment
(host, Docker, packages, git commit), and validity.

`index.sqlite` is a convenience index for the API and dashboard; the JSON files are the
source of truth (`make bench-index` rebuilds it). `results/live/status.json` lets any process
follow a run, and creating `results/live/cancel` (`make bench-stop`) stops it after the current
second. A second matrix refuses to start while one is running.

### Validity

A run that completes can still be **invalid**. The reason is recorded and the run stays
in the results, flagged:

- the host stalled for more than 1 s during the window (sleep, VM pause);
- a worker process used ≥ 0.9 cores of user CPU, so its interpreter lock, not the database, was
  the bottleneck (use fewer `--threads-per-process`, or a bigger host). Kernel time (socket I/O)
  runs without the lock and is reported separately;
- more than 1% of operations failed for reasons other than contention (connection, timeout,
  constraint, other);
- a lookup of a dataset key found nothing (the data doesn't match the key model);
- a client crashed or was still blocked after the grace period;
- a cold run whose page-cache drop failed.

Contention that outlasts the retries (a deadlock, write conflict, serialization failure or lock
timeout on all 5 attempts) does **not** invalidate a run. It is how the engine behaves under that
load: it counts as an error, is reported as `contention_failure_rate`, and adds a warning.
Contention depends on scale. At `SCALE=0.01` the catalog has 1,000 products and the most popular
one is in about a quarter of all checkouts. At `SCALE=1` (100,000 products), the top product
gets about 0.1% of line picks.

After a matrix, `make check` (run automatically unless `--no-integrity-check`) verifies on every
engine that each product's stock equals the sum of its ledger rows and that each order's
`item_count` and `total_cents` match its lines. A violation means a transaction was not atomic.

### Client drivers

| Engine | Driver | Notes |
|---|---|---|
| PostgreSQL | psycopg 3 (libpq, binary) | autocommit plus explicit transactions; server-side prepared after 5 executions (driver default) |
| MySQL | PyMySQL (pure Python) | `CLIENT_FOUND_ROWS`, so an UPDATE reports matched rows like the other engines |
| MongoDB | PyMongo (C extensions) | `w:"majority"`, `j:true`, `timeoutMS` = operation timeout |

All connections are unencrypted, on every engine. MySQL Connector/Python was ruled out: without
TLS it can't fetch the server's RSA key, so a `caching_sha2_password` login fails whenever the
server's auth cache is empty, which is the case after every cold restart.
PyMySQL spends more client CPU per operation than the other two drivers. That cost is in the
measured latency, the same way an application would pay it. If it ever caps MySQL's
throughput, the client-bound check above marks the run invalid.

The per-operation time limit (`--op-timeout`, default 30 s): PostgreSQL `statement_timeout`;
MySQL `max_execution_time` for reads, with writes bounded by the 10 s lock-wait timeout;
MongoDB `timeoutMS` (sent to the server as `maxTimeMS`).

## Fairness model

A benchmark is only as credible as its controls. Every engine gets the same envelope, the same
durability guarantee, the same isolation level and the same comparison semantics. Each engine's
cache is sized by **its own vendor's rule** rather than by a number picked to favour one engine.

| Control | PostgreSQL 16 | MySQL 8.4 | MongoDB 7 |
|---|---|---|---|
| CPU / memory / swap | 2 vCPU / 4 GiB / none | 2 vCPU / 4 GiB / none | 2 vCPU / 4 GiB / none |
| Primary cache (vendor rule) | `shared_buffers` 1 GiB (25%) | buffer pool 2 GiB (50% for ≤ 4 GiB hosts) | WiredTiger 1.5 GiB (50% of RAM − 1 GiB) |
| Commit durable on return | `fsync` + `synchronous_commit=on` | `flush_log_at_trx_commit=1` + `sync_binlog=1` | `w:"majority"` + journal (`writeConcernMajorityJournalDefault`) |
| Replication log kept on | WAL (`wal_level=replica`) | binlog | oplog (single-node replica set) |
| Torn-page protection | `full_page_writes` | doublewrite buffer | copy-on-write checkpoints |
| Page checksums | `--data-checksums` | always on | always on |
| Isolation | READ COMMITTED | READ COMMITTED (set explicitly) | snapshot (in transactions) |
| String comparison | `C.UTF-8` (byte order) | `utf8mb4_0900_bin` | binary |
| Lock wait | `lock_timeout` 10 s | `innodb_lock_wait_timeout` 10 s | write conflict → `TransientTransactionError` |
| Max connections | 300 | 300 | 300 |
| Cold cache stays cold | (no prewarm loaded) | buffer-pool dump/load **disabled** | (no cache persistence) |

Two details matter for correctness:

- `memswap_limit == mem_limit`: under memory pressure an engine shows cache misses (or gets
  OOM-killed). It never swaps, which would silently distort latency.
- MySQL reloads its buffer pool at startup by default, which would turn a "cold" restart warm.
  PolyBench turns that off.

If you change `DB_MEM_LIMIT`, recompute the four cache values with the formulas in `.env.example`.

## Schema design

### Logical model (both profiles)

| Entity | PostgreSQL / MySQL | MongoDB |
|---|---|---|
| users | `users` | `users` |
| products | `products` (attributes as `JSONB` / `JSON`) | `products` (attributes sub-document) |
| orders | `orders` + `order_items` (PK `(order_id, line_no)`) | `orders` with **embedded** `items[]` |
| stock movements | `inventory_ledger` | `inventory_ledger` (written in W5 multi-document transactions) |

Cross-engine rules:

- **Profiles change physical design only.** Rows and documents are identical in both
  profiles, so a baseline-vs-optimized delta measures indexing and partitioning, nothing else.
- **No foreign-key constraints.** InnoDB silently creates an index for every FK, which would
  break MySQL's PK-only baseline, and MySQL partitioned tables cannot take part in FKs at all.
  The deterministic generator guarantees referential integrity instead.
- **Application-allocated BIGINT keys** (no sequences or auto-increment), so every engine
  ingests the same key pattern. In MongoDB, `_id` is the same integer.
- **Integer cents and millisecond timestamps** round-trip exactly through BSON int64 and Date.
- Column types and CHECK constraints are mirrored by MongoDB `$jsonSchema` validators, so every
  engine pays for the same integrity checks on writes.

### Physical profiles

| | baseline | optimized |
|---|---|---|
| `orders` (SQL) | heap/clustered table, PK `(order_id)` | **monthly RANGE partitions** on `created_at`: 24 months + `p_history` + `p_future` = 26; PK `(order_id, created_at)` |
| `orders` W2 index | none: the order-history query scans | `(user_id, status, created_at DESC)`, local to each partition |
| `inventory_ledger` W4 index | none | `(product_id, created_at DESC)` |
| MongoDB | `_id` only | the same two compound indexes in ESR order |

The dataset window is **[2024-01-01, 2026-01-01)**, and rows written during benchmark runs land
in `p_future`. Partitioning has a price, and PolyBench measures it rather than hiding it: a
partitioned table's PK must include the partition key, so a lookup by `order_id` **alone** probes
all 26 partitions. Access paths that know `created_at` prune to one partition. MongoDB has no
single-node range partitioning; range sharding is the distributed equivalent and is out of scope.

### How profiles are applied

`schema.sh` runs DDL through each engine's own CLI inside its container. Secondary indexes are
built **after** the bulk load (`reset → load → finalize`), because one sorted build beats
row-by-row maintenance. `migrate` converts a loaded dataset in place:

- **PostgreSQL**: one transaction. Rename, create the target layout, copy, assert row counts,
  drop, build indexes. Any failure rolls back.
- **MySQL**: DDL auto-commits, so each step is guarded. On failure the original table is renamed
  back and the profile marker restored. The copy runs with `sql_log_bin=0`.
- **MongoDB**: indexes are brought to exactly the target profile's set.

Each engine records `profile`, `schema_state` and `schema_version` in `polybench_meta`. Every
benchmark run reads them back and stores them with its results, so a run can never be mislabeled.

## Connecting from the host

| Engine | Host endpoint | Notes |
|---|---|---|
| PostgreSQL | `127.0.0.1:55432` | user/db `polybench` |
| MySQL | `127.0.0.1:53306` | user `polybench`, root `polybench-root` |
| MongoDB | `mongodb://polybench:polybench@127.0.0.1:57017/polybench?authSource=admin&directConnection=true` | host clients need `directConnection=true`: the replica-set member advertises `mongo:27017`, which resolves only inside the compose network |
