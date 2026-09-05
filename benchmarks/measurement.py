"""ghz measurement, semantic preflight, and conservative acceptance gates."""

import json
import time

from runtime import json_write


def validate_response(case, value):
    if case.response == "stream":
        if not isinstance(value, list) or not value or not value[-1].get("isFinal"):
            raise RuntimeError(f"{case.name}: missing final analytics stream message")
        if int(value[-1].get("rowCount", 0)) <= 0 or value[-1].get("truncated"):
            raise RuntimeError(f"{case.name}: empty or truncated analytics result")
    elif not isinstance(value, dict):
        raise RuntimeError(f"{case.name}: expected an object response")
    elif case.response == "insert" and (not value.get("success") or int(value.get("insertedId", 0)) <= 0):
        raise RuntimeError(f"{case.name}: RPC returned OK without inserting a row")
    elif case.response == "row" and str(value.get("data", {}).get("id")) != str(case.sample["id"]):
        raise RuntimeError(f"{case.name}: missing or incorrect row identity")
    elif case.response == "search" and not value.get("hits"):
        raise RuntimeError(f"{case.name}: expected matching search results")
    elif case.response == "empty-search" and value.get("hits"):
        raise RuntimeError(f"{case.name}: expected no matching search results")
    elif case.response == "count" and int(value.get("count", 0)) <= 0:
        raise RuntimeError(f"{case.name}: expected a positive count")


def preflight(fixture, selected):
    for case in selected:
        value = fixture.runtime.rpc(case.rpc, case.sample, fixture.tokens[case.role])
        validate_response(case, value)
        fixture.account(case, 1)
    fixture.verify()


def summarize(raw, target_rate, duration, returncode, p95, p99, performance_gates=True):
    count = int(raw["count"])
    ok = int(raw.get("statusCodeDistribution", {}).get("OK", 0))
    seconds = float(raw["total"]) / 1e9
    percentiles = {int(item["percentage"]): float(item["latency"]) / 1e6
                   for item in raw.get("latencyDistribution", [])}
    valid = (count > 0 and seconds > 0 and returncode == 0 and ok == count
             and all(key in percentiles for key in (50, 95, 99)))
    successful_rps = ok / seconds if seconds > 0 else 0
    rate_met = target_rate is None or successful_rps >= target_rate * 0.99
    passed = valid and (not performance_gates or (
        rate_met and percentiles.get(95, float("inf")) <= p95
        and percentiles.get(99, float("inf")) <= p99))
    return {"count": count, "ok": ok, "errors": count - ok, "elapsed_s": seconds,
            "successful_rps": successful_rps, "target_rps": target_rate,
            "measurement_s": duration, "p50_ms": percentiles.get(50),
            "p95_ms": percentiles.get(95), "p99_ms": percentiles.get(99),
            "valid": valid, "rate_met": rate_met, "passed": passed,
            "exit_code": returncode, "performance_gates": performance_gates}


def public_raw(raw):
    # ghz serializes request metadata in its options. Preserve timing samples
    # and failures, but never copy its authentication-bearing configuration.
    keys = ("date", "count", "total", "average", "fastest", "slowest", "rps",
            "errorDistribution", "statusCodeDistribution", "latencyDistribution", "histogram", "details")
    return {key: raw[key] for key in keys if key in raw}


def measure(fixture, selected, args, label, duration, rates=None, concurrency=None):
    runtime = fixture.runtime
    runtime.stage(f"{label}: {', '.join(case.name for case in selected)} for {duration}s"
                  + (f" at {sum(rates.values())} total RPC/s" if rates else ""))
    before = database_snapshot(runtime)
    processes = []
    start = time.monotonic()
    for case in selected:
        stem = f"{label}-{case.name}"
        data_file = runtime.work / (stem + "-data.json")
        metadata_file = runtime.work / (stem + "-metadata.json")
        raw_file = runtime.work / (stem + "-raw.json")
        metadata = {"authorization": "Bearer " + fixture.tokens[case.role]}
        if case.rpc.endswith("/PostTableData"):
            metadata.update({"idempotency-key": "{{.UUID}}", "operation-created-at": "{{.Timestamp}}"})
        json_write(data_file, case.data)
        json_write(metadata_file, metadata)
        metadata_file.chmod(0o600)
        workers = concurrency or args.concurrency[0]
        rate = rates[case.name] if rates else None
        command = ["ghz", "--insecure", "--call", case.rpc, "--data-file", str(data_file),
                   "--metadata-file", str(metadata_file), "--connections", str(min(args.connections, workers)),
                   "--concurrency", str(workers), "--duration", f"{duration}s", "--duration-stop", "wait",
                   "--timeout", "5s", "--count-errors", "--format", "json", "--output", str(raw_file)]
        if rate is not None:
            command.extend(["--async", "--rps", str(rate)])
        command.append(runtime.target)
        process, log = runtime.spawn(command, stem)
        processes.append((case, process, raw_file, metadata_file, stem, rate, time.monotonic() - start, log))
    runtime.wait([item[1] for item in processes], duration + 30)
    diagnostics = {}
    for case, process, raw_file, metadata_file, stem, rate, offset, log in processes:
        log.seek(0)
        diagnostic = log.read()
        for token in fixture.tokens.values():
            if token:
                diagnostic = diagnostic.replace(token, "<redacted>")
        diagnostics[stem] = diagnostic[-8000:]
        (runtime.output / (stem + "-ghz.log")).write_text(diagnostics[stem])
    rows = []
    for case, process, raw_file, metadata_file, stem, rate, offset, log in processes:
        if not raw_file.exists():
            detail = diagnostics[stem].strip() or "ghz emitted no diagnostic output"
            raise RuntimeError(f"{case.name}: ghz exited {process.returncode} without a result: {detail}")
        raw = json.loads(raw_file.read_text())
        json_write(runtime.output / (stem + ".json"), public_raw(raw))
        summary = summarize(raw, rate, duration, process.returncode, args.p95_ms, args.p99_ms,
                            performance_gates=label not in ("smoke", "baseline", "stress"))
        summary.update({"case": case.name, "phase": label, "concurrency": concurrency or args.concurrency[0],
                        "launch_offset_s": offset, "raw_file": stem + ".json"})
        fixture.account(case, summary["ok"])
        rows.append(summary)
        raw_file.unlink()
        metadata_file.unlink()
    runtime.save(label + "-summary.json", rows)
    runtime.save(label + "-database.json", {"before": before, "after": database_snapshot(runtime)})
    fixture.verify()
    if label == "warmup" and not all(row["valid"] for row in rows):
        raise RuntimeError("Warm-up had failed RPCs; fixture is not valid for measurement")
    return rows


def database_snapshot(runtime):
    return json.loads(runtime.sql("""
        SELECT json_build_object(
          'database', (SELECT row_to_json(d) FROM pg_stat_database d WHERE datname = current_database()),
          'activity', (SELECT json_agg(row_to_json(a)) FROM (
              SELECT state, wait_event_type, wait_event, COUNT(*) AS connections
              FROM pg_stat_activity WHERE datname = current_database()
              GROUP BY state, wait_event_type, wait_event) a),
          'pending_index_jobs', (SELECT COUNT(*) FROM search_index_outbox))
    """))
