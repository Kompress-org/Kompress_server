"""Generate self-contained HTML and SVG exclusively from saved run artifacts."""

from collections import defaultdict
from html import escape
import json
from pathlib import Path
import statistics

from runtime import json_write
from suites import allocate_rates


def capacity(results, metadata):
    groups = defaultdict(list)
    for trial in results:
        if trial["suite"] == "mixed":
            groups[(trial["size"], trial["rate"])].append(trial)
    config = metadata["config"]
    expected_repetitions = int(config["repetitions"])
    candidates = []
    for (size, rate), trials in sorted(groups.items()):
        repetitions = {trial["repetition"] for trial in trials}
        rates = allocate_rates(rate)
        def eligible(trial):
            rows = trial["rows"]
            return (trial["passed"] and not trial["error"] and len(rows) == len(rates)
                    and {row["case"] for row in rows} == set(rates)
                    and all(row["performance_gates"] and row["valid"] and row["passed"]
                            and row["errors"] == 0 and row["ok"] == row["count"]
                            and row["phase"] == "window-1"
                            and row["measurement_s"] >= 300 and row["elapsed_s"] >= 300 * 0.99
                            and row["target_rps"] == rates[row["case"]]
                            and row["successful_rps"] >= rates[row["case"]] * 0.99
                            and 0 <= row["p95_ms"] <= config["p95_ms"]
                            and 0 <= row["p99_ms"] <= config["p99_ms"] for row in rows))
        confirmed = (expected_repetitions >= 3 and config["duration"] >= 300
                     and config["warmup"] >= 60
                     and len(trials) == expected_repetitions
                     and repetitions == set(range(1, expected_repetitions + 1))
                     and all(eligible(trial) for trial in trials))
        if confirmed:
            candidates.append({"size": size, "target_rps": rate,
                               "minimum_successful_rps": min(
                                   sum(row["ok"] for row in trial["rows"]) /
                                   max(row["launch_offset_s"] + row["elapsed_s"] for row in trial["rows"])
                                   for trial in trials),
                               "worst_operation_p95_ms": max(row["p95_ms"] for trial in trials for row in trial["rows"]),
                               "worst_operation_p99_ms": max(row["p99_ms"] for trial in trials for row in trial["rows"]),
                               "errors": 0, "repetitions": expected_repetitions,
                               "measurement_s": config["duration"]})
    return candidates


def chart(points, title, ylabel):
    width, height = 960, 360
    left, right, top, bottom = 90, 30, 45, 100
    chart_width, chart_height = width - left - right, height - top - bottom
    maximum = max((value for _, value in points), default=1) or 1
    maximum *= 1.1
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img">',
             f'<title>{escape(title)}</title>', '<rect width="100%" height="100%" fill="white"/>',
             f'<text x="{left}" y="25" font-family="sans-serif" font-size="18">{escape(title)}</text>']
    for step in range(5):
        value = maximum * step / 4
        y = top + chart_height * (1 - step / 4)
        parts.extend([f'<path d="M{left},{y}h{chart_width}" stroke="#ddd"/>',
                      f'<text x="{left - 10}" y="{y + 4}" text-anchor="end" font-family="sans-serif" font-size="12">{value:.1f}</text>'])
    for index, (label, value) in enumerate(points):
        slot = chart_width / max(1, len(points))
        x = left + slot * index + slot * 0.15
        bar_height = value / maximum * chart_height
        parts.extend([f'<rect x="{x}" y="{top + chart_height - bar_height}" width="{slot * 0.7}" height="{bar_height}" fill="#2563eb"/>',
                      f'<text x="{x}" y="{top + chart_height + 18}" transform="rotate(25 {x} {top + chart_height + 18})" font-family="sans-serif" font-size="11">{escape(label)}</text>'])
    parts.append(f'<text x="15" y="{height - 12}" font-family="sans-serif" font-size="12">{escape(ylabel)}</text></svg>')
    return "\n".join(parts)


def render(directory):
    directory = Path(directory)
    metadata = json.loads((directory / "metadata.json").read_text())
    results = json.loads((directory / "results.json").read_text())
    completion_file = directory / "completion.json"
    completed = completion_file.exists() and json.loads(completion_file.read_text()).get("completed")
    confirmed = capacity(results, metadata) if completed else []
    from report_typst import render_typst
    render_typst(directory, metadata, results, completed)
    charts = directory / "charts"
    charts.mkdir(exist_ok=True)
    groups = defaultdict(list)
    table = []
    failures = []
    for trial in results:
        if trial["error"]:
            failures.append(f"{trial['directory']}: {trial['error']}")
        for row in trial["rows"]:
            key = (trial["suite"], trial["size"], row["case"], row["concurrency"], trial["rate"], row["phase"])
            groups[key].append(row)
    for key, rows in sorted(groups.items(), key=lambda item: str(item[0])):
        suite, size, case, workers, rate, phase = key
        entry = {"suite": suite, "size": size, "case": case, "workers": workers, "target_rps": rate,
                 "phase": phase, "samples": len(rows), "errors": sum(row["errors"] for row in rows),
                 "passed": all(row["passed"] for row in rows),
                 "performance_gates": all(row["performance_gates"] for row in rows)}
        for metric in ("successful_rps", "p50_ms", "p95_ms", "p99_ms"):
            values = [row[metric] for row in rows if row[metric] is not None]
            entry[metric] = statistics.median(values) if len(values) == len(rows) else None
        table.append(entry)
    json_write(directory / "report-data.json", {"confirmed_mixed_rates": confirmed, "measurements": table})
    gallery = []
    for suite in sorted({entry["suite"] for entry in table} - {"smoke"}):
        selected = [entry for entry in table if entry["suite"] == suite]
        # Separate charts keep high-count endpoints from obscuring slower workloads.
        for metric, unit in (("successful_rps", "Successful RPC/s"), ("p95_ms", "p95 latency (ms)")):
            points = [(f"{entry['case']} {entry['size']} c{entry['workers']}"
                       + (f" r{entry['target_rps']}" if entry['target_rps'] else "")
                       + (f" {entry['phase']}" if suite in ("soak", "stress") else ""), entry[metric])
                      for entry in selected if entry[metric] is not None]
            for page in range(0, len(points), 10):
                filename = f"{suite}-{metric}-{page // 10 + 1}.svg"
                svg = chart(points[page:page + 10], f"{suite}: {unit}", unit)
                (charts / filename).write_text(svg)
                gallery.append(svg)
    headline = "No confirmed mixed-workload capacity result yet."
    if confirmed:
        headline = "Confirmed mixed-workload rates: " + "; ".join(
            f"{item['minimum_successful_rps']:.1f} successful RPC/s minimum across {item['repetitions']} trials "
            f"of {item['measurement_s']}s ({item['size']} dataset; target {item['target_rps']} RPC/s); "
            f"worst operation p95 {item['worst_operation_p95_ms']:.2f} ms, "
            f"p99 {item['worst_operation_p99_ms']:.2f} ms; zero RPC errors" for item in confirmed)
    status = "Completed" if completed else "Incomplete run — partial measurements only"
    cells = []
    for entry in table:
        values = [entry["suite"], entry["size"], entry["case"], entry["phase"], entry["workers"],
                  entry["target_rps"] or "—", entry["samples"],
                  *[f"{entry[key]:.2f}" if entry[key] is not None else "missing"
                    for key in ("successful_rps", "p50_ms", "p95_ms", "p99_ms")],
                  entry["errors"], ("PASS" if entry["performance_gates"] else "CORRECTNESS ONLY") if entry["passed"] else "FAIL"]
        cells.append("<tr>" + "".join(f"<td>{escape(str(value))}</td>" for value in values) + "</tr>")
    limitations = "".join(f"<li>{escape(item)}</li>" for item in metadata["limitations"])
    failure_html = "".join(f"<li>{escape(item)}</li>" for item in failures)
    page = f'''<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Server benchmark report</title>
<style>body{{font:16px/1.5 system-ui,sans-serif;margin:40px auto;padding:0 24px;max-width:1200px;color:#172033}}
table{{border-collapse:collapse;font-size:13px;width:100%}}td,th{{padding:8px;border-bottom:1px solid #ddd;text-align:left}}
.scroll{{overflow:auto}}svg{{width:100%;height:auto;margin:20px 0}}pre{{white-space:pre-wrap;overflow-wrap:anywhere}}
.status{{padding:16px;background:#eef2ff}}h1,h2{{line-height:1.2}}</style>
<h1>Server benchmark report</h1><p class="status">{escape(status)}. {escape(headline)}</p>
<p>Measured {escape(metadata['started_at'])}. Synthetic authenticated gRPC operations on a shared host.
These results do not represent a count of users. Capacity confirmation requires all configured trials
(at least three), each with 60 seconds of warm-up and five minutes of measurement.</p>
<p>Latency values below are medians of per-trial percentiles, not pooled percentiles.
Stress is a short saturation observation, not confirmed sustained capacity. Smoke results check correctness only.
Errors remain visible. PASS uses the saved response-time targets, successful throughput and integrity checks.
Per-operation rates use ghz total time including draining outstanding calls. Confirmed aggregate throughput
uses successful request counts over the full phase span, including generator launch offsets and drain time.
Headline latency is the worst per-operation percentile across all qualifying trials, not a pooled percentile.</p>
<h2>Measurements</h2><div class="scroll"><table><thead><tr>
<th>Suite</th><th>Size</th><th>Case</th><th>Window</th><th>Workers</th><th>Mixed target RPC/s</th><th>Trials</th>
<th>OK RPC/s</th><th>p50 ms</th><th>p95 ms</th><th>p99 ms</th><th>Errors</th><th>Result</th>
</tr></thead><tbody>{''.join(cells)}</tbody></table></div>
{''.join(gallery)}<h2>Failures</h2><ul>{failure_html or '<li>None recorded.</li>'}</ul>
<h2>Scope and limitations</h2><ul>{limitations}</ul>
<h2>Run provenance and configuration</h2><pre>{escape(json.dumps(metadata, indent=2))}</pre>
<p>Raw timings, resource samples, workload definitions and integrity results accompany this report.
Review server/database logs before publishing them; they are not embedded here.</p></html>'''
    (directory / "report.html").write_text(page)


def compile_pdf(directory):
    import subprocess
    directory = Path(directory).resolve()
    temporary = directory / "report.pending.pdf"
    target = directory / "report.pdf"
    log = directory / "typst.log"
    try:
        with log.open("w") as output:
            result = subprocess.run(["typst", "compile", str(directory / "report.typ"), str(temporary)],
                                    stdout=output, stderr=subprocess.STDOUT, timeout=120)
        if result.returncode != 0 or not temporary.exists():
            raise RuntimeError(f"PDF compilation failed; see {log}")
        temporary.replace(target)
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"PDF compilation timed out; see {log}") from error
    finally:
        temporary.unlink(missing_ok=True)
    return target
