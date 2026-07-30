# Benchmarks

Reproducible gRPC load tests and publication-ready reports for the server.
Run commands from the `server` directory with a dedicated `TEST_DATABASE_URL`
in `.env_test`.

## Run

Requirements: release server binary, PostgreSQL, `ghz`, `grpcurl`, `jq`,
`python3`, `psql`, and `sqlx`. Typst is optional; without it the suite still
generates report source, data, and SVG charts, but not the PDF.

```sh
cargo build --release -p server

# Broad API, write-path, and integrity benchmark
./benchmarks/benchmark_server.sh

# Large dataset, point-read, count, and search benchmark
./benchmarks/benchmark_enterprise_scale.sh
```

Both runners start an isolated server and reset the dedicated test database
before and after the run. Do not point `.env_test` at development or production
data. Set `BENCH_KEEP_TEST_DB=1` or `ENTERPRISE_BENCH_KEEP_TEST_DB=1` to retain
the populated database.

## Methodology

Each case runs once by default, which keeps a run short but leaves every figure
a single sample. Raise `BENCH_REPETITIONS` (or `ENTERPRISE_BENCH_REPETITIONS`)
for anything you intend to publish: reports then use the median across
repetitions and show the observed sample range as whiskers on the charts.
Ten initial read requests are excluded as warm-up; mutating
operations are not hidden from the post-run integrity accounting. The runners
retain raw `ghz` JSON, check database and index correctness, inspect server
errors, capture hardware/toolchain/Git metadata, and generate SVG charts plus a
Typst PDF.

For a report-quality run on an otherwise idle machine:

```sh
BENCH_DURATION=30s \
BENCH_REPETITIONS=5 \
BENCH_WARMUP_REQUESTS=100 \
BENCH_CONCURRENCIES="8 32 128" \
./benchmarks/benchmark_server.sh

ENTERPRISE_BENCH_DURATION=30s \
ENTERPRISE_BENCH_REPETITIONS=5 \
ENTERPRISE_BENCH_WARMUP_REQUESTS=100 \
ENTERPRISE_BENCH_CONCURRENCIES="8 32 64" \
./benchmarks/benchmark_enterprise_scale.sh
```

The enterprise dataset defaults to 250,000 customers, 100,000 products,
500,000 orders, and 2,000,000 order lines. A smaller smoke run can override
`ENTERPRISE_CUSTOMER_ROWS`, `ENTERPRISE_PRODUCT_ROWS`,
`ENTERPRISE_ORDER_ROWS`, and `ENTERPRISE_ORDER_LINE_ROWS`.

## Results

Each run creates `benchmark-results/<suite>-<timestamp>/` containing:

- `report.pdf`, `report.typ`, and `charts/*.svg`
- `report-data.json`, `metadata.json`, and `config.json`
- unaggregated `summary.tsv` and raw `ghz` JSON samples
- verification results and `server.log`
- enterprise load-rate and database-size measurements

Generate a report again from an existing result directory:

```sh
# Enterprise suite
python3 benchmarks/generate_report.py \
  --kind enterprise benchmark-results/enterprise-<timestamp>

# Full-stack suite
python3 benchmarks/generate_report.py \
  --kind server benchmark-results/server-<timestamp>
```

This reads only the saved result files; it does not start the server or access
PostgreSQL. It overwrites the generated report and charts while leaving the raw
benchmark JSON and TSV files unchanged.

If the report source and charts were generated without Typst installed, compile
the PDF manually:

```sh
typst compile \
  --root benchmark-results/enterprise-<timestamp> \
  benchmark-results/enterprise-<timestamp>/report.typ \
  benchmark-results/enterprise-<timestamp>/report.pdf
```

Compare matching cases and concurrency levels with an earlier result:

```sh
ENTERPRISE_BENCH_BASELINE=benchmark-results/enterprise-<previous-timestamp> \
./benchmarks/benchmark_enterprise_scale.sh
```

Use `BENCH_BASELINE` for the full-stack suite. Baseline deltas are saved in
`report-data.json` and summarized in the PDF.
