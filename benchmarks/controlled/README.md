# Controlled load

`run.py` selects one rate-limited mixed trial, defaulting to 200 RPC/s for 240
seconds after a 20-second warm-up. `workloads.py` defines this family and the
optional isolated/scale/soak diagnostics. Shared infrastructure is in `../shared`.

From the repository root:

```sh
python3 -B server/benchmarks/controlled/run.py --features full --execute
```

See [the benchmark guide](../README.md) for interpretation and saved results.
