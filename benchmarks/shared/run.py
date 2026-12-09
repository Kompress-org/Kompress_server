#!/usr/bin/env python3
"""Plan by default; execute only with --execute. Never builds or installs tools."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid
import fcntl

from fixtures import Fixture
from measurement import measure, preflight
from runtime import GIB, Runtime, available_memory, cgroup_path, cpu_allocation, digest, json_write
from suites import SIZES, SUITES, allocate_rates, cases
from progress import show_status, status_text, write_status, display_progress, finish_progress


HERE = Path(__file__).resolve().parent.parent
WORKSPACE = HERE.parent.parent


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--list", action="store_true")
    result.add_argument("--full", action="store_true", help="Execute every suite; soak uses the lowest requested rate")
    result.add_argument("--stress", action="store_true", help="Execute one 10-second low-load baseline and one 30-second stress phase")
    result.add_argument("--plan", action="store_true", help="Print plan without executing, including with --full")
    result.add_argument("--status", action="store_true", help="Show status of the latest monitored run")
    result.add_argument("--watch", action="store_true", help="Watch the latest run until it passes, fails or is cancelled")
    result.add_argument("--suite", choices=SUITES, action="append")
    result.add_argument("--size", choices=SIZES, default="small")
    result.add_argument("--duration", type=int, default=60, help="Seconds per measurement window")
    result.add_argument("--warmup", type=int, default=20, help="Seconds, separately measured and excluded")
    result.add_argument("--repetitions", type=int, default=3)
    result.add_argument("--concurrency", type=int, nargs="+", default=[1, 8, 32, 64])
    result.add_argument("--connections", type=int, default=4, help="Per ghz process; clamped to worker count")
    result.add_argument("--rates", type=int, nargs="+", default=[50, 100, 200, 400, 800])
    result.add_argument("--soak-windows", type=int, default=30)
    result.add_argument("--seed", type=int, default=20260905)
    result.add_argument("--pool", type=int, default=32)
    result.add_argument("--p95-ms", type=float, default=250)
    result.add_argument("--p99-ms", type=float, default=1000)
    result.add_argument("--disk-gib", type=int, default=8)
    result.add_argument("--binary", type=Path, default=WORKSPACE / "target/release/server")
    result.add_argument("--features", required=False, help="Actual build features, e.g. default or full; recorded as operator declaration")
    result.add_argument("--output", type=Path)
    result.add_argument("--report", type=Path, help="Regenerate HTML/SVG/Typst from an existing result directory")
    result.add_argument("--fresh-fixtures", action="store_true", help="Rebuild the heavy fixture for every case/concurrency")
    result.add_argument("--execute", action="store_true")
    result.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    return result


def jobs(args):
    result = []
    for name in args.suite or ["smoke"]:
        suite = SUITES[name]
        sizes = list(SIZES) if suite.mode == "scale" else [args.size]
        for size in sizes:
            if suite.mode == "stress":
                result.append({"suite": name, "size": size, "repetition": 1,
                               "cases": list(suite.cases), "rate": None, "concurrency": args.concurrency[-1]})
                continue
            repetitions = 1 if suite.mode == "smoke" else args.repetitions
            for repetition in range(1, repetitions + 1):
                if suite.mode in ("mixed", "soak"):
                    for rate in ([min(args.rates)] if suite.mode == "soak" else args.rates):
                        result.append({"suite": name, "size": size, "repetition": repetition,
                                       "cases": list(suite.cases), "rate": rate, "concurrency": args.concurrency[-1]})
                elif suite.mode == "smoke":
                    result.append({"suite": name, "size": size, "repetition": 1,
                                   "cases": list(suite.cases), "rate": None, "concurrency": 1})
                else:
                    for concurrency in args.concurrency:
                        for case in suite.cases:
                            result.append({"suite": name, "size": size, "repetition": repetition,
                                           "cases": [case], "rate": None, "concurrency": concurrency})
    return result


def validate(args):
    for name in ("duration", "warmup", "repetitions", "connections", "soak_windows", "pool", "disk_gib", "p95_ms", "p99_ms"):
        if not 0 < getattr(args, name):
            raise ValueError(f"--{name.replace('_', '-')} must be positive")
    if args.pool > 80:
        raise ValueError("--pool must leave connections for administration (maximum 80)")
    if any(value < 1 for value in args.concurrency):
        raise ValueError("Concurrency must be positive")
    if len(set(args.concurrency)) != len(args.concurrency) or len(set(args.rates)) != len(args.rates):
        raise ValueError("Duplicate rates/concurrencies would mislabel independent repetitions")
    for rate in args.rates:
        allocate_rates(rate)
    if "soak" in (args.suite or []) and len(args.rates) != 1 and not args.full:
        raise ValueError("soak requires exactly one --rates value")
    if args.execute and not args.features:
        raise ValueError("Execution requires --features describing the actual supplied binary")
    declared = set((args.features or "").split(","))
    if "full" in declared or "full-embed" in declared:
        declared.update(("tantivy", "datafusion"))
    if args.execute:
        for name in args.suite or ["smoke"]:
            feature = SUITES[name].feature
            if feature and not set(feature.split(",")).issubset(declared):
                raise ValueError(f"{name} requires {feature}; supply a matching binary and --features")


def metadata(args, allowed, reserved, memory):
    def read(command, cwd=None):
        result = subprocess.run(command, cwd=cwd, text=True, capture_output=True, timeout=10, check=True)
        return (result.stdout or result.stderr).strip()
    return {"started_at": datetime.now(timezone.utc).isoformat(), "binary": str(args.binary),
            "binary_sha256": digest(args.binary), "features_declared": args.features,
            "source_revision_at_run": read(["git", "rev-parse", "HEAD"], HERE.parent),
            "source_dirty_at_run": bool(read(["git", "status", "--porcelain"], HERE.parent)),
            "workspace_revision_at_run": read(["git", "rev-parse", "HEAD"], WORKSPACE),
            "workspace_dirty_at_run": bool(read(["git", "status", "--porcelain"], WORKSPACE)),
            "harness_sha256": {str(path.relative_to(HERE)): digest(path) for path in sorted(HERE.rglob("*.py"))},
            "source_provenance": "Source state is recorded separately; binary-to-source correspondence is not attested.",
            "cpu_topology": read(["lscpu", "-e=CPU,CORE,SOCKET"]), "cpu_model": read(["lscpu"]),
            "allowed_cpus": allowed, "reserved_cpus": reserved, "memory_max_bytes": memory,
            "host_memory_reserve_bytes": 5 * GIB, "postgresql": read(["postgres", "--version"]),
            "ghz": read(["ghz", "--version"]), "grpcurl": read(["grpcurl", "--version"]),
            "postgres_config": {"shared_buffers": "1GB", "work_mem": "8MB", "max_connections": 100},
            "config": {key: str(value) if isinstance(value, Path) else value for key, value in vars(args).items()
                       if key not in ("worker", "report")},
            "limitations": ["Synthetic operation mix; not observed production traffic or concurrent user count.",
                            "Localhost plaintext gRPC; database, generator and server share resources.",
                            "Other host applications are not stopped and can introduce noise.",
                            "ghz asynchronous target rates do not expose scheduler lag; achieved successful RPS is checked conservatively.",
                            "Read warm-up is warm-cache; fresh fixtures do not imply cold OS/database caches.",
                            "Fixtures use gRPC staged imports; setup throughput includes grpcurl process/reflection overhead."]}


def execute_worker(args):
    cg = cgroup_path()
    memory_max = cg.joinpath("memory.max").read_text().strip()
    if memory_max == "max" or int(memory_max) > 18 * GIB:
        raise RuntimeError("Worker must run inside the launcher's limited cgroup")
    summary = []
    output = args.output
    plan = jobs(args)
    runtime = None
    fixture = None
    for number, job in enumerate(plan, 1):
        write_status(output, state="running", trial=number, trials=len(plan), suite=job["suite"])
        name = f"{number:04d}-{job['suite']}-{job['size']}-r{job['repetition']}"
        reuse = job["suite"] == "heavy" and not args.fresh_fixtures
        if runtime is None:
            work = Path(tempfile.mkdtemp(prefix="trial-", dir=args.worker))
            runtime = Runtime(args, work, output / name)
            fixture = None
        else:
            runtime.save_logs()
            runtime.output = output / name
            runtime.output.mkdir()
        next_job = plan[number] if number < len(plan) else None
        keep_fixture = reuse and next_job is not None and all(
            next_job[key] == job[key] for key in ("suite", "size", "repetition"))
        print(f"{name}: {', '.join(job['cases'])}, rate={job['rate']}, workers={job['concurrency']}", flush=True)
        rows = []
        error = None
        try:
            if fixture is None:
                runtime.start()
                fixture = Fixture(runtime, SIZES[job["size"]])
                fixture.prepare()
            runtime.save("starting-counts.json", dict(fixture.expected))
            runtime.save("fixture-policy.json", {"shared": reuse, "order": number,
                                                 "starting_rows": dict(fixture.expected)})
            runtime.save("initial-health.json", fixture.rpc("search.SearchHealth", "GetHealth", {}, "data"))
            selected = [cases(fixture.size, args.seed, fixture.table_ids, fixture.journal_id)[case]
                        for case in job["cases"]]
            runtime.save("workload.json", [{"name": case.name, "rpc": case.rpc, "data": case.data,
                                           "role": case.role} for case in selected])
            if any(case.name.startswith("fulltext-") for case in selected):
                fixture.enable_fulltext()
            runtime.stage("Preflight: " + ", ".join(case.name for case in selected))
            preflight(fixture, selected, verify=not reuse)
            rates = allocate_rates(job["rate"]) if job["rate"] else None
            if job["suite"] == "stress":
                for phase, seconds, phase_rates, workers in (
                    ("baseline", 10, allocate_rates(10), 1),
                    ("stress", args.duration, None, job["concurrency"]),
                ):
                    measured = measure(fixture, selected, args, phase, seconds, phase_rates, workers)
                    rows.extend(measured)
                    print(f"\n{phase.upper()}: {sum(row['count'] for row in measured):,} requests, "
                          f"{sum(row['errors'] for row in measured):,} errors", flush=True)
                    for row in measured:
                        print(f"  {row['case']}: {row['successful_rps']:.1f} successful RPC/s; "
                              f"p50 {row['p50_ms']} ms; p95 {row['p95_ms']} ms", flush=True)
            elif job["suite"] == "smoke":
                # Validate ghz template expansion too, without creating a throughput headline.
                for case in selected:
                    rows.extend(measure(fixture, [case], args, "smoke", 1, {case.name: 10}, 1))
            else:
                measure(fixture, selected, args, "warmup", args.warmup, rates, job["concurrency"], verify=not reuse)
                windows = args.soak_windows if job["suite"] == "soak" else 1
                for window in range(1, windows + 1):
                    rows.extend(measure(fixture, selected, args, f"window-{window}", args.duration,
                                        rates, job["concurrency"], verify=not reuse))
                    runtime.save(f"health-{window}.json", fixture.rpc("search.SearchHealth", "GetHealth", {}, "data"))
            if reuse:
                catalog = cases(fixture.size, args.seed, fixture.table_ids, fixture.journal_id)
                next_writes = keep_fixture and any(catalog[name].table for name in next_job["cases"])
                if not keep_fixture or (any(case.table for case in selected) and not next_writes):
                    fixture.verify()
        except Exception as failure:
            phase = json.loads((output / "status.json").read_text()).get("phase", "unknown stage")
            error = f"{phase}: {failure}"
            if not rows:
                for path in sorted(runtime.output.glob("*-summary.json")):
                    if path.name != "warmup-summary.json":
                        rows.extend(json.loads(path.read_text()))
        finally:
            if error is not None or not keep_fixture:
                runtime.close()
                # Resolve and check each exact child before removing disposable data.
                if work.resolve().parent != args.worker.resolve() or not work.name.startswith("trial-"):
                    raise RuntimeError("Refusing unexpected temporary cleanup path")
                shutil.rmtree(work)
                runtime = None
        record = {**job, "directory": name, "rows": rows, "error": error,
                  "passed": error is None and bool(rows) and all(row["passed"] for row in rows)}
        summary.append(record)
        print(f"{'PASS' if record['passed'] else 'FAIL'} {name}", flush=True)
        json_write(output / "results.json", summary)
        from report import render
        render(output)
        if error:
            raise RuntimeError(f"{name}: {error}. Partial results retained in {output}")
    json_write(output / "completion.json", {"completed": True, "trials": len(summary),
                                           "finished_at": datetime.now(timezone.utc).isoformat()})
    from report import render
    render(output)
    print(f"Report: {output / 'report.html'}", flush=True)
    return 0 if all(record["passed"] for record in summary) else 1


def launch(args):
    root = HERE.parent / "benchmark-results"
    root.mkdir(exist_ok=True)
    with (root / "runner.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("A benchmark runner is already active. Use --watch to monitor it.")
        return launch_locked(args)


def launch_locked(args):
    for command in ("systemd-run", "systemctl", "taskset", "lscpu", "ghz", "grpcurl", "initdb", "postgres", "createdb", "typst"):
        if not shutil.which(command):
            raise RuntimeError(f"Missing {command}; no tools are installed automatically")
    args.binary = args.binary.resolve(strict=True)
    if not os.access(args.binary, os.X_OK):
        raise RuntimeError("The supplied binary is not executable")
    allowed, reserved = cpu_allocation()
    memory = min(18 * GIB, available_memory() - 5 * GIB)
    if memory < 2 * GIB:
        raise RuntimeError("Insufficient memory after reserving 5 GiB")
    if shutil.disk_usage("/tmp").free < (args.disk_gib + 2) * GIB:
        raise RuntimeError("Insufficient disk space for the requested budget plus 2 GiB headroom")
    args.output = (args.output or HERE.parent / "benchmark-results" /
                   (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8])).resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    args.output.chmod(0o700)
    json_write(args.output / "metadata.json", metadata(args, allowed, reserved, memory))
    write_status(args.output, state="starting", output=str(args.output), trial=0, trials=len(jobs(args)), started_at=time.time(),
                 phase="Launching resource scope", phase_started_at=time.time())
    json_write(HERE.parent / "benchmark-results/latest.json", {"output": str(args.output)})
    work = Path(tempfile.mkdtemp(prefix="kompress-capacity-", dir="/tmp")).resolve()
    unit = "kompress-benchmark-" + uuid.uuid4().hex + ".scope"
    try:
        original = sys.argv[1:]
        # Append absolute paths so worker cwd cannot change their interpretation.
        command = ["systemd-run", "--user", "--scope", "--quiet", "--unit", unit,
                   "--property", f"AllowedCPUs={' '.join(map(str, allowed))}",
                   "--property", f"MemoryMax={memory}", "--property", "MemorySwapMax=0",
                   "taskset", "-c", ",".join(map(str, allowed)), sys.executable, "-B", str(HERE / "shared/run.py"),
                   *original, "--worker", str(work), "--output", str(args.output), "--binary", str(args.binary)]
        with (args.output / "runner.log").open("w") as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            while process.poll() is None:
                display_progress(json.loads((args.output / "status.json").read_text()))
                time.sleep(0.5)
            code = process.returncode
        if (args.output / "results.json").exists():
            write_status(args.output, phase="Compiling PDF", phase_started_at=time.time())
            display_progress(json.loads((args.output / "status.json").read_text()))
            from report import render, compile_pdf
            render(args.output)
            pdf = compile_pdf(args.output)
        else:
            pdf = None
        result_file = args.output / "results.json"
        results = json.loads(result_file.read_text()) if result_file.exists() else []
        failure = next((result["error"] for result in reversed(results) if result.get("error")), None)
        write_status(args.output, state="passed" if code == 0 else "failed",
                     phase="Run finished" if code == 0 else "Run failed; see results.json and trial logs",
                     exit_code=code, error=failure)
        finish_progress()
        print(f"{'PASS' if code == 0 else 'FAIL'} | PDF: {pdf}" if pdf else
              f"FAIL | Results: {args.output} | Details: {args.output / 'runner.log'}", flush=True)
        return code
    except BaseException as error:
        write_status(args.output, state="cancelled" if isinstance(error, KeyboardInterrupt) else "failed",
                     error=str(error), phase="Stopping run")
        raise
    finally:
        finish_progress()
        # Stop the whole scope even if the worker was killed before its finally block.
        subprocess.run(["systemctl", "--user", "stop", unit], capture_output=True, timeout=30)
        status = subprocess.run(["systemctl", "--user", "is-active", unit],
                                capture_output=True, text=True, timeout=10)
        if status.returncode not in (3, 4) or status.stdout.strip() not in ("inactive", "failed", "unknown"):
            raise RuntimeError(f"Cannot verify scope {unit} stopped; temporary data retained at {work}")
        if work.parent != Path("/tmp") or not work.name.startswith("kompress-capacity-"):
            raise RuntimeError("Refusing unexpected temporary cleanup path")
        shutil.rmtree(work)


def main():
    args = parser().parse_args()
    if args.status or args.watch:
        try:
            show_status(HERE.parent / "benchmark-results", follow=args.watch)
        except KeyboardInterrupt:
            print("Monitoring stopped; the benchmark continues in its original terminal.")
        return 0
    if args.stress and args.full:
        raise ValueError("Choose --stress or --full, not both")
    if args.stress:
        supplied = {argument.split("=", 1)[0] for argument in sys.argv[1:] if argument.startswith("--")}
        args.suite = ["stress"]
        args.repetitions = 1
        if "--duration" not in supplied:
            args.duration = 30
        if "--concurrency" not in supplied:
            args.concurrency = [32]
        args.execute = not args.plan
    elif args.full:
        supplied = {argument.split("=", 1)[0] for argument in sys.argv[1:] if argument.startswith("--")}
        for option, value in {"repetitions": 1, "concurrency": [8], "rates": [50, 100, 200], "soak_windows": 10}.items():
            if "--" + option.replace("_", "-") not in supplied:
                setattr(args, option, value)
        args.suite = list(SUITES)
        args.execute = not args.plan
    elif args.plan:
        args.execute = False
    if args.list:
        for name, suite in SUITES.items():
            print(f"{name:14} {suite.description}" + (f" [requires {suite.feature}]" if suite.feature else ""))
        return 0
    if args.report:
        from report import render, compile_pdf
        render(args.report.resolve())
        print(f"PDF: {compile_pdf(args.report)}")
        return 0
    validate(args)
    if not args.execute:
        plan = jobs(args)
        print(json.dumps({"execute": False, "trials": len(plan), "jobs": plan}, indent=2))
        return 0
    return execute_worker(args) if args.worker else launch(args)


if __name__ == "__main__":
    def interrupted(signum, frame):
        raise RuntimeError(f"Interrupted by signal {signum}")
    signal.signal(signal.SIGTERM, interrupted)
    try:
        sys.exit(main())
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError, KeyboardInterrupt) as error:
        print(f"Benchmark stopped: {error}", file=sys.stderr)
        sys.exit(2)
