# Heavy load

`run.py` selects one unpaced mixed trial for 240 seconds after a 20-second
warm-up. `workloads.py` defines the heavy workload and the optional shorter
baseline/stress comparison. Shared infrastructure is in `../shared`.

From the repository root:

```sh
python3 -B server/benchmarks/heavy/run.py --features full --execute
```

The default is 32 workers per operation (128 total), not 32 total workers.
There is no arrival-rate cap. Increase to `--concurrency 64` for 256 total workers.
No repetitions or concurrency sweeps run unless explicitly requested.

Read throughput alongside mean/p95/p99, errors and integrity in `report.typ`
or `report.html`. A failed latency gate does not erase the observed measurements.
See [the benchmark guide](../README.md) for scope and resource limits.
