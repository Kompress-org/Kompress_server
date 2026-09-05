# Server benchmarks

Two workload families share one gRPC fixture, measurement, and reporting implementation:

- `controlled/`: responsiveness at a specified arrival rate; also owns the optional isolated API, scale, and soak workload definitions.
- `heavy/`: unpaced mixed traffic with a fixed number of workers, plus the optional short baseline/stress comparison.
- `shared/`: gRPC fixtures, process/resource limits, ghz measurement, reporting, and harness tests.

## Controlled load

From the repository root:

```sh
python3 -B server/benchmarks/controlled/run.py --features full --execute
```

One small fixture, 20 seconds of warm-up, one 240-second measurement at 200 total
RPC/s. Traffic is 40% customer reads, 30% indexed customer searches, 20% linked
line inserts, and 10% customer inserts. There are no repetitions or rate sweeps.
This measures responsiveness at the chosen load, not maximum throughput.

## Heavy load

```sh
python3 -B server/benchmarks/heavy/run.py --features full --execute
```

One small fixture, 20 seconds of warm-up, one 240-second measurement. Four ghz
processes each have 32 workers: 128 total workers continuously send reads,
searches, linked inserts, and customer inserts with no request-rate cap.
Each worker waits for a response before sending another request, so slow
responses naturally reduce arrivals. The resulting operation mix depends on
operation speed; it is not the controlled test's fixed 40/30/20/10 distribution.

To increase pressure, use `--concurrency 64` (256 total workers). A single
concurrency value still means one trial. Several values explicitly request
separate trials. The server connection pool defaults to 32. These measurements
establish behavior at the configured pressure, not an absolute maximum or a
claim that arbitrary traffic can be sustained.

Both presets print a plan without starting anything if `--execute` is omitted.
Override `--duration`, `--warmup`, `--size`, or `--repetitions` explicitly if needed.
Setup and full integrity verification add time beyond the 260 timed seconds.
Use `shared/run.py` for advanced suite selection; the two family entry points
already select their workload and should not be combined with `--suite`,
`--full`, or `--stress`.

## Results

Every run saves `server/benchmark-results/<run>/` containing:

- `report.typ`: standalone Typst description of the experiment, measured throughput,
  mean/p50/p95/p99 latency, errors, integrity, hardware, and limitations.
- `report.html` and `charts/*.svg`: browsable report and charts.
- `metadata.json`, `results.json`, and per-trial raw ghz JSON, fixture ingestion
  timings, health snapshots, integrity results, resource samples, and private logs.

The completed controlled run is
`server/benchmark-results/20260905T164319-7f121480/report.typ`.
It completed 48,000 requests over a four-minute measurement with no RPC errors
and passing integrity checks. All four operation p99 values were below 19 ms.
This is one observed localhost run on the small dataset.

Regenerate all report formats from saved results without starting services:

```sh
python3 -B server/benchmarks/shared/run.py --report server/benchmark-results/RUN_DIRECTORY
```

Compile a saved Typst report to PDF if desired:

```sh
typst compile server/benchmark-results/RUN_DIRECTORY/report.typ server/benchmark-results/RUN_DIRECTORY/report.pdf
```

Monitor the current run from another terminal:

```sh
python3 -B server/benchmarks/shared/run.py --watch
```

`--status` prints once. Ctrl+C in the original benchmark terminal stops the run
and cleans up its owned processes; stopping the monitor does not stop the run.

## Interpretation and correctness

All data setup and verification use public gRPC APIs. Fixtures use staged
imports of 100 rows per commit, with explicit import permissions and current
import-contract revisions. Read-only quantity-ledger fields are maintained by
the server. Fixture import throughput includes grpcurl process/reflection
overhead and is separate from timed ghz request throughput.

Small starts with 1,000 customers, 500 products, 2,000 orders and 10,000 lines.
Medium starts with 100,000 / 50,000 / 200,000 / 1,000,000; large starts with
250,000 / 100,000 / 500,000 / 2,000,000. All fixtures include accounting setup
and initially empty calculated-line and delivery tables. Writes grow the data.
Fresh fixtures do not mean cold caches. Integrity checks read every product
stock and line total, reconcile counts, and check journal summaries and balance.
They run between phases, outside the measurement interval.

PASS requires zero RPC errors, matching integrity, p95 at most 250 ms and p99 at
most 1,000 ms by default. Controlled traffic must achieve at least 99% of each
operation's requested rate. Change thresholds with `--p95-ms` / `--p99-ms`.
A heavy run can finish but fail responsiveness thresholds; its measured values
remain in the report. Failed or incomplete runs are not labeled achievements.

Aggregate Typst throughput divides successful counts by the full phase span,
including launch offsets and drain time. Per-operation throughput uses its own
ghz elapsed time. Percentiles describe individual operations, not pooled data.
The HTML confirmed mixed-load headline requires at least three independent
five-minute trials after one-minute warm-ups; neither default preset claims it.

The server, PostgreSQL and generators share localhost CPU/memory resources.
These are synthetic server workloads, not browser rendering, WAN latency,
concurrent user counts, or production guarantees. Generator and database limits
can affect throughput. Hardware allocation, features and the binary hash are
saved; the recorded source revision is not proof of binary/source correspondence.

## Prerequisites and resource limits

Use an existing release server binary (default `target/release/server`) and
supply its actual feature set with `--features`. Required installed tools:
Python 3, ghz, grpcurl, PostgreSQL (initdb, postgres, createdb), systemd-run,
systemctl, taskset and lscpu. No build, installation, or Nix realization runs.

Each trial creates its own disposable PostgreSQL cluster and server in a unique
`/tmp` directory. Existing services are not reconfigured. The runner reserves
one physical CPU core, limits the scope to at most 18 GiB RAM, reserves 5 GiB
host memory, and disables scope swap. The default disk abort budget is 8 GiB,
with 2 GiB free-space headroom; periodic sampling is not a filesystem quota.
Large API-loaded fixtures and sustained writes can reach this budget. Owned
processes must stop before cleanup; if that cannot be verified, the exact
retained directory is reported. Only one benchmark runner may run at a time.

## Harness tests

New artifact-free tests for the two presets and Typst evidence:

```sh
cd server/benchmarks/shared
python3 -B -m unittest test_modes
```

The remaining harness tests are in `shared/test_benchmarks.py`. Follow repository
rules when selecting tests; no server build or existing Rust test is needed to
exercise the Python harness.
