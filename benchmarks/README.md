# Server benchmarks

## Short comparison: normal latency versus stress

From `server/benchmarks`:

```sh
python3 -B run.py --stress --features full
```

One small dataset is prepared once. The runner measures ten seconds at a low
load (10 total RPC/s), then thirty seconds with 32 workers for each of four
operations and no rate limit. No repeated trials, concurrency sweeps, separate
warm-up, or extra suites run. Setup and cleanup add time to the forty seconds
of measurement. The existing resource limits and `--watch` monitor still apply.

Both phases exercise customer reads, indexed SQL searches, linked line inserts,
and customer inserts. The low-load mix is 40/30/20/10%; stress uses equal worker
counts, so its achieved mix depends on operation speed. This compares low-load
latency against saturated throughput, not the same fixed arrival distribution.
The dataset grows through the two phases; starting from a fresh snapshot between
phases would require additional setup. Phase timings and row checks are saved.

Counts, errors, successful RPC/s, and p50/p95 latency print after each phase and
are included in the HTML report. Both phases must meet the configured p95/p99 latency thresholds as well as
RPC and integrity checks. A short stress PASS is still an observation, not
confirmation of sustained capacity. Use `--duration` to
change stress duration and `--concurrency` to change stress workers per operation.

## Start and monitor

From this directory (`server/benchmarks`), using your existing full-feature binary:

```sh
python3 -B run.py --full --features full
```

This starts all twelve suites in the foreground. It prints the active trial,
setup/load/measurement stage, elapsed stage time, and a resource heartbeat every
five seconds. It ends with PASS/FAIL and the report location. **Ctrl+C in this
terminal stops the benchmark and cleans up its owned processes.**

From another terminal in the same directory:

```sh
python3 -B run.py --watch
```

The monitor exits when the run finishes or fails; Ctrl+C there stops only the
monitor. Use `--status` for a single snapshot. Status comes from the runner's
saved heartbeat, not process-name matching. A missing heartbeat is marked stale.
Concurrent launches are rejected while the existing runner holds its lock.

The `--full` preset runs one repetition, eight workers per case, mixed rates
50/100/200 RPC/s, and ten soak windows at the lowest rate. It retains the normal
20-second warm-up and 60-second measurement intervals. Scale still exercises
all three dataset sizes. This is a complete exploratory suite, not a confirmed
maximum-capacity claim; long repeated mixed trials remain a separate publication
confirmation step. Dataset setup can dominate runtime. Inspect the exact trials
without starting them using `python3 -B run.py --full --plan`.

Explicit flags override preset settings. The runner never builds or installs
anything. This command requires the existing binary to actually include `full`.
Setup loads fixtures through gRPC staged imports, committing 100 rows at a time
with visible progress and separately recorded end-to-end ingestion throughput.
Timeouts retain redacted subprocess logs and identify the failing command/stage.

The benchmark harness is split into workload definitions (`suites.py`), current
API fixtures (`fixtures.py`), process/resource management (`runtime.py`), ghz
measurements (`measurement.py`), orchestration (`run.py`), and saved-data reports
(`report.py`). It does not build the server, install dependencies, or use
`.env_test`. The old two shell suites and their report generator are replaced.

**Implementation status:** prepared for execution, not yet validated against a
running server. No performance results have been collected with this harness.
Run the new Python unit tests and then the small smoke suite before a long run.

## What each suite measures

| Suite | Measured work | Interpretation |
| --- | --- | --- |
| `smoke` | Authenticated reads/searches, plain and linked inserts, quantity-ledger writes; semantic checks and short ghz template probes | Setup/API correctness, not publishable performance |
| `metadata` | Profile tree, table structure, validation rules, scripts, authorization snapshot | Cost of metadata/form preparation RPCs; not browser rendering |
| `reads` | Repeated hot customer, varied customers, linked order lines, exact customer count | Separates cache-friendly reads, varied access, link hydration, and counting |
| `sql-search` | Indexed exact customer-name matches, indexed number ranges, unindexed no-match line scans | SQL search selectivity/index cost; the scan is intentionally adverse |
| `writes` | Customer insert, order-line insert with two links, equivalent insert with a Steel money calculation | Plain persistence versus relationship resolution and script validation |
| `contention` | Delivery inserts whose Steel effect adds to product stock: one product versus varied products | Shared quantity-ledger contention versus distributed updates; checks projected stock |
| `accounting` | Balanced debit/credit pair appended to one journal; accounting status lookup | Journal/account projection contention and status aggregation; not independent new invoices |
| `mixed` | Concurrent 40% varied customer reads, 30% indexed SQL searches, 20% linked line inserts, 10% customer inserts | Main website workload: response times and successful throughput under specified incoming rates |
| `scale` | Varied customer/line reads, count, indexed search, unindexed scan at small, medium, and large sizes | How dataset growth changes the same operations; setup ingestion is reported separately |
| `soak` | The mixed workload at one rate over consecutive windows, with growing data | Changes in latency, memory, and index backlog over time; not independent repetitions per window |
| `fulltext` | Tantivy search and count after explicit customer reindex/readiness | Full-text query performance on prepared data; requires `tantivy` |
| `analytics` | DataFusion catalog, streamed 100-row projection, grouped count over lines | Analytical execution plus complete stream receipt; requires `datafusion` |

Every timed RPC includes transport, authentication/authorization and the normal
server/database work. Setup uses administrator APIs; row workloads use an
accountant with explicit profile-scoped grants. New row writes use unique
idempotency keys and operation timestamps.

These are synthetic operations, not complete user sessions. They do not measure
optimistic update/archive workflows, staged imports, document rendering,
backup/restore, period closing, exchange-rate ingestion, TLS, or WAN latency.
Do not describe this as coverage of every server operation. Those workflows
need their own dependent-request drivers and correctness contracts.

## Inspect without starting anything

Run from the repository root. Use `-B` to prevent Python bytecode caches.

```sh
python3 -B server/benchmarks/run.py --list
python3 -B server/benchmarks/run.py --suite mixed --size medium
python3 -B server/benchmarks/run.py --suite reads --suite writes --concurrency 1 8 32
```

Without `--execute`, the command prints the exact trial plan and exits without
creating files, contacting a server, or checking/launching external tools.
Selecting several suites is supported; each retains its own measurements.
The explicit `--full` preset selects every suite; ordinary invocations select
only the requested suites.

## Prerequisites and resource limits

Execution requires an existing release binary and existing installations of
Python 3, `ghz`, `grpcurl`, PostgreSQL (`initdb`, `postgres`, `createdb`),
`systemd-run`, `systemctl`, `taskset`, and `lscpu`. The host must provide cgroup
v2 and a user systemd manager able to apply `AllowedCPUs` and `MemoryMax`.
No fallback silently drops resource limits. Missing tools are an error.

The launcher discovers CPU sibling topology and reserves one entire physical
core. On the inspected six-core/twelve-thread machine this excludes CPUs 0 and
6, leaving CPUs 1–5 and 7–11. Server, dedicated PostgreSQL, and all generators
run together inside that CPU/memory scope. Existing development services remain
running and are not reconfigured.

The memory ceiling is `min(18 GiB, MemAvailable - 5 GiB)` at launch, with no
benchmark swap. Once per second the harness checks available host memory and
stops if it drops below 5 GiB or the cgroup records a memory-limit event.
Unrelated applications can still consume memory between samples; the harness
cannot guarantee an instantaneous host-wide reserve.

Each trial gets its own PostgreSQL cluster, database, sockets, server port,
credentials, and Tantivy directory inside one tracked `mktemp`-style directory
under `/tmp`. All fixture creation, catalog lookup, verification, and workload
traffic use public gRPC APIs and column aliases. PostgreSQL tools only manage
the disposable database lifecycle; the harness never queries its tables directly.

The default disk budget is 8 GiB for active temporary files plus accumulated
report artifacts. Sizes are sampled every ten seconds, so this is an abort
threshold, not a filesystem quota. A further 2 GiB free-space reserve is checked.
All owned processes are stopped before their exact temporary directory is
removed, including on failure/interruption. If scope termination cannot be
verified, cleanup refuses deletion and reports the location for inspection.

Builds and long runs still require the authorizations specified by repository
`AGENTS.md`. Preparing these scripts does not authorize executing them.

## Execute selected suites after authorization

The supplied binary's actual feature set must be declared with `--features`.
`full` includes both Tantivy and DataFusion. This is recorded as an operator
declaration; it is not inferred from a mutable Cargo fingerprint. Feature suites
also exercise the corresponding capability before measurement.

```sh
# First validate current API contracts and generated requests.
python3 -B server/benchmarks/run.py --suite smoke --features default --execute

# Isolated operations; fresh dataset for every case/concurrency/repetition.
python3 -B server/benchmarks/run.py --suite reads --suite sql-search \
  --suite writes --suite contention --size small --features default --execute

# Include the real production feature set when measuring a full-feature build.
python3 -B server/benchmarks/run.py --suite fulltext --suite analytics \
  --size medium --features full --execute
```

Defaults: 20-second warm-up, 60-second timed intervals, three repetitions,
concurrencies 1/8/32/64, up to four connections per generator, and server pool
size 32. Connections are clamped to concurrency. PostgreSQL uses 1 GiB shared
buffers, 8 MiB work memory, and 100 maximum connections; these settings are
included in the report. Change the server pool with `--pool` and record that
choice when comparing runs.

Mixed/soak use the last requested concurrency value for **each** of four ghz
processes. With the defaults that is 64 workers and four connections per
operation class, not 64 simultaneous users. Isolated suites sweep every
requested concurrency value. Soak requires one rate, supplied explicitly.

## Website run sequence

First explore rates with short intervals. Every rate gets a fresh fixture.

```sh
python3 -B server/benchmarks/run.py --suite mixed --size medium \
  --rates 50 100 200 400 800 --duration 60 --warmup 20 --repetitions 1 \
  --features full --execute
```

Then choose passing and failing rates from the actual exploratory results.
The following `200 300` values are examples, not predicted capacity:

```sh
python3 -B server/benchmarks/run.py --suite mixed --size medium \
  --rates 200 300 --duration 300 --warmup 60 --repetitions 3 \
  --features full --execute

# Stability at a confirmed passing rate, for thirty one-minute windows.
python3 -B server/benchmarks/run.py --suite soak --size medium \
  --rates 200 --duration 60 --warmup 60 --soak-windows 30 --repetitions 1 \
  --features full --execute
```

Rates must be multiples of ten so all four shares are exact. Warm-up writes
are counted for integrity but excluded from final measurements. Repetitions
start from fresh data, followed by identical preflight and warm-up protocols.
Warm-up is duration-based, so its write count depends on achieved throughput;
the resulting starting counts are saved. This is warm-cache testing: the
runner does not flush host caches or claim cold-cache results.

Soak is a **windowed endurance test**: generators reconnect between windows,
and integrity/statistics collection introduces gaps. Resources are sampled
throughout, but this does not reproduce a perfectly uninterrupted arrival stream.

The mixed runner uses ghz asynchronous, rate-limited calls with five-second RPC
timeouts, then drains outstanding requests. Four processes launch together
with measured launch offsets; the intervals are approximately aligned, not a
single perfectly synchronized scheduler. `ghz` does not expose scheduler lag
here. Successful RPS includes its drain time, and each operation must achieve
at least 99% of its requested rate. A generator-limited failure is not proof
that the server has reached its capacity. See [ghz options](https://ghz.sh/docs/options).

## Datasets and cost

| Size | Customers | Products | Orders | Order lines |
| --- | ---: | ---: | ---: | ---: |
| small | 1,000 | 500 | 2,000 | 10,000 |
| medium | 100,000 | 50,000 | 200,000 | 1,000,000 |
| large | 250,000 | 100,000 | 500,000 | 2,000,000 |

All sizes also include initially empty calculated-line/delivery tables, an
ACCOUNT catalogue with accounts 311 and 601, and one balanced journal. Creating
the catalogue enables accounting; its account rows are inserted through the API
before posting the journal. Table definitions and scripts are created through the API;
fixture rows use BeginTableDataImport, StageTableDataImport, and
CommitTableDataImport, exercising server validation, persistence, history, and
indexing side effects. Each commit contains at most 100 rows, in dependency
order. Fixture ingestion rows/s and elapsed time are saved in `fixture.json`;
these include grpcurl startup/reflection and are separate from ghz workload
latency and throughput. Large fixtures can take substantially longer and use
more disk than direct database loading. Fulltext explicitly reindexes customers
before measurement; other suites record index health.

Integrity verification uses gRPC counts and paginated SearchTable reads to check
all product stocks and line totals, plus journal summaries and accounting status.
It runs outside timed intervals and can be expensive for large datasets.

Varied-ID requests use deterministic coprime stepping with a saved seed. Every
fifth ID request targets the first 1% of IDs; the rest traverse the full fixture.
This is a defined synthetic hot set, not a random production-access model.
SQL exact searches vary over the same customer distribution. The range and
unindexed-miss cases deliberately use fixed queries for repeatable comparison.

Fresh setup for every isolated case can be expensive. Inspect the printed plan
before execution: `scale` runs all three sizes for every selected concurrency
and repetition. Do not start with all suites on the large dataset.

## Results and acceptance

Each run creates `server/benchmark-results/<timestamp>-<id>/` with:

- `metadata.json`: immutable run-time binary hash, declared features, hardware,
  Git state, tool versions, and configuration. Git state describes the source
  tree at measurement time; it does not prove that the binary matches it.
- `results.json`, `completion.json`: trials and completion state. Failure retains
  partial results; incomplete runs cannot produce a confirmed capacity headline.
- `report.html`, `report-data.json`, `charts/*.svg`: website-ready, self-contained
  HTML and individually exportable SVG charts. Failed measurements stay visible.
- Per-trial workload/fixture files, raw ghz timing JSON with authentication
  options removed, separate warm-up summaries, verification, and private logs.
- `resources.jsonl`: host memory, cgroup memory/CPU, per-process CPU/RSS, and disk
  samples. SearchHealth gRPC snapshots bracket measurements and expose pending
  index jobs; index health is also saved per window.

The default acceptance gates are per-operation p95 ≤250 ms, p99 ≤1,000 ms,
zero RPC failures, valid percentiles, successful write reconciliation, and for
mixed load at least 99% of each target rate. Thresholds are experiment choices,
configurable with `--p95-ms`/`--p99-ms`, not product guarantees. Raw observations
remain available even when a performance gate fails. Missing responses, broken
setup, invalid persisted state, and resource aborts stop the run.

Smoke checks RPC success, valid measurements and persisted correctness only;
its short probes are exempt from throughput and latency acceptance gates.

A confirmed mixed-workload headline additionally requires at least three
complete independent repetitions, each with at least 60 seconds of warm-up and
300 seconds of measurement. A short smoke/exploratory run cannot become a
capacity headline. Confirmed headlines show the minimum achieved aggregate successful RPC/s across
repetitions, the worst per-operation p95/p99, zero RPC errors, trial duration,
repetition count, and dataset size. Aggregate throughput uses the full phase span
including generator launch offsets and drain time. The requested rate is shown
as context, not substituted for achieved throughput. These are tested passing
rates, not an exact maximum or a user count. Inspect generator
resource use and indexing backlog before making a sustainability claim.

The charts and table use medians across repetitions of each metric. A median
of per-run p99 values is not the p99 of pooled requests; repetitions remain in
the raw results. Do not compare runs with different data sizes/features/pools
as if only the server code changed. No automatic baseline claim is made.

Report regeneration never consults the current server, database, or Git tree:

```sh
python3 -B server/benchmarks/run.py --report server/benchmark-results/RUN_DIRECTORY
```

The HTML embeds its SVGs and needs no frontend dependencies. It includes no
invented results or cross-product comparisons. Review diagnostic logs separately
before publishing them; they are not included in the HTML.

## Harness tests

These are new standard-library tests for workload/API drift, rate allocation,
resource reservation, result validation, write accounting, token removal, and
report provenance. They do not compile Rust, start services, install packages,
or retain temporary artifacts.

```sh
cd server/benchmarks
python3 -B -m unittest test_benchmarks
```
