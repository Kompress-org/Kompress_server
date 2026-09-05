# Heavy load

From the repository root:

```sh
python3 -B server/benchmarks/heavy/run.py --features full --execute
```

Quick default: one shared fixture, each API case separately at 128 workers,
3-second warm-up and 10-second measurement, with no rate cap or repetitions.
The 32 cases take about 7 minutes of timed work, plus one setup and verification.
Writes grow the dataset; every case records its starting counts and runs in a
fixed order. Full integrity verification occurs after groups of writes and at
the end, rather than around every read or warm-up.

For the thorough version with fresh fixtures and two concurrency levels:

```sh
python3 -B server/benchmarks/heavy/run.py --features full --execute \
  --fresh-fixtures --concurrency 8 128 --warmup 10 --duration 30
```

Terminal output is a compact progress bar followed by the final PDF path.
Detailed output is retained in `runner.log`. The report includes successful
throughput, latency, errors, fixture reuse and starting counts. The quick mode
is an exploratory run, not independent confirmation of a capacity limit.
