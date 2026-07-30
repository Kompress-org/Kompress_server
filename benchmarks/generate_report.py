#!/usr/bin/env python3
"""Generate reproducible SVG charts and a Typst benchmark report."""

from __future__ import annotations

import argparse
import csv
import hashlib
import html
import json
import math
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


COLORS = [
    "#2563eb",
    "#0891b2",
    "#059669",
    "#7c3aed",
    "#d97706",
    "#dc2626",
    "#4f46e5",
    "#0f766e",
]
INK = "#14213d"
MUTED = "#64748b"
GRID = "#dbe4ef"
PAPER = "#ffffff"


def command_output(command: list[str]) -> str:
    try:
        result = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "unavailable"
    output = (result.stdout or result.stderr).strip().splitlines()
    return output[0] if output else "unavailable"


def read_json(path: Path, default: Any) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def read_tsv(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle, delimiter="\t"))


def infer_legacy_config(
    result_dir: Path,
    kind: str,
    summary: list[dict[str, str]],
) -> dict[str, Any]:
    """Recover report metadata from result bundles created before config.json."""
    config: dict[str, Any] = {
        "suite": "enterprise-scale" if kind == "enterprise" else "full-stack",
        "run_id": result_dir.name.rsplit("-", 1)[-1],
        "concurrencies": " ".join(
            str(value)
            for value in sorted({integer(row.get("concurrency")) for row in summary})
        ),
        "repetitions": max(
            (
                len(
                    [
                        candidate
                        for candidate in summary
                        if candidate.get("case") == row.get("case")
                        and candidate.get("concurrency") == row.get("concurrency")
                    ]
                )
                for row in summary
            ),
            default=1,
        ),
        "warmup_requests": 0,
    }
    raw_files = sorted(result_dir.glob("*-c*.json"))
    if raw_files:
        raw = read_json(raw_files[0], {})
        options = raw.get("options", {})
        duration_ns = integer(options.get("duration"))
        config["duration"] = f"{duration_ns / 1_000_000_000:g}s" if duration_ns else "unknown"
        config["connections"] = integer(options.get("connections"))
        data = options.get("data", {})
        if isinstance(data, dict) and data.get("profileName"):
            config["profile"] = data["profileName"]

    report_text = ""
    try:
        report_text = (result_dir / "report.txt").read_text(encoding="utf-8")
    except FileNotFoundError:
        pass
    rows_match = re.search(
        r"Rows: customers=(\d+) products=(\d+) orders=(\d+) "
        r"order_lines=(\d+) total=(\d+)",
        report_text,
    )
    if rows_match:
        customers, products, orders, order_lines, total = map(int, rows_match.groups())
        config["dataset"] = {
            "customers": customers,
            "products": products,
            "orders": orders,
            "order_lines": order_lines,
            "total": total,
        }
    profile_match = re.search(r"^Profile: (.+)$", report_text, re.MULTILINE)
    if profile_match:
        config["profile"] = profile_match.group(1)
    return config


def number(value: str | int | float | None) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def integer(value: str | int | float | None) -> int:
    return int(number(value))


def median(values: list[float]) -> float:
    return statistics.median(values) if values else 0.0


def fmt(value: float, digits: int = 1) -> str:
    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if abs(value) >= 1_000:
        return f"{value / 1_000:.1f}k"
    return f"{value:.{digits}f}"


def typst_string(value: Any) -> str:
    return json.dumps(str(value), ensure_ascii=False)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError:
        return "unavailable"
    return digest.hexdigest()


def host_metadata(result_dir: Path) -> dict[str, Any]:
    server_dir = Path(__file__).resolve().parent.parent
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass

    memory_bytes = 0
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemTotal:"):
                memory_bytes = int(line.split()[1]) * 1024
                break
    except (OSError, ValueError):
        pass

    git_commit = command_output(["git", "-C", str(server_dir), "rev-parse", "HEAD"])
    git_status = command_output(["git", "-C", str(server_dir), "status", "--porcelain"])
    binary = server_dir.parent / "target" / "release" / "server"
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "host": platform.node() or "unknown",
        "os": platform.platform(),
        "kernel": platform.release(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count() or 0,
        "memory_bytes": memory_bytes,
        "git_commit": git_commit,
        "git_dirty": git_status not in ("", "unavailable"),
        "rustc": command_output(["rustc", "--version"]),
        "postgresql": command_output(["psql", "--version"]),
        "ghz": command_output(["ghz", "--version"]),
        "typst": command_output(["typst", "--version"]),
        "server_binary": str(binary),
        "server_binary_sha256": sha256(binary),
        "result_directory": str(result_dir.resolve()),
    }


def aggregate(rows: list[dict[str, str]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, int], list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        groups[(row.get("case", "unknown"), integer(row.get("concurrency")))].append(row)

    result = []
    metric_names = ("requests", "rps", "average_ms", "p50_ms", "p95_ms", "p99_ms")
    for (case, concurrency), samples in sorted(groups.items()):
        item: dict[str, Any] = {
            "case": case,
            "concurrency": concurrency,
            "repetitions": len(samples),
            "errors": sum(integer(sample.get("errors")) for sample in samples),
            "ok": sum(integer(sample.get("ok")) for sample in samples),
        }
        for metric in metric_names:
            values = [number(sample.get(metric)) for sample in samples]
            item[metric] = median(values)
            item[f"{metric}_min"] = min(values, default=0)
            item[f"{metric}_max"] = max(values, default=0)
        total = item["ok"] + item["errors"]
        item["error_rate"] = item["errors"] / total * 100 if total else 0
        result.append(item)
    return result


def verification_status(path: Path) -> dict[str, Any]:
    passes = 0
    failures = 0
    failed_checks: list[str] = []
    for row in read_tsv(path):
        status = (row.get("status") or row.get("status\r") or "").upper()
        name = row.get("check", "unknown")
        if status == "PASS":
            passes += 1
        elif status == "FAIL":
            failures += 1
            failed_checks.append(name)
    return {"passes": passes, "failures": failures, "failed_checks": failed_checks}


def svg_document(width: int, height: int, body: str) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">'
        f'<rect width="100%" height="100%" rx="14" fill="{PAPER}"/>'
        '<style>text{font-family:Inter,DejaVu Sans,sans-serif}'
        '.label{fill:#14213d;font-size:13px}.small{fill:#64748b;font-size:11px}'
        '.title{fill:#14213d;font-size:17px;font-weight:700}</style>'
        f"{body}</svg>"
    )


def horizontal_chart(
    path: Path,
    title: str,
    rows: list[dict[str, Any]],
    metric: str,
    unit: str,
    *,
    log_scale: bool = False,
    footer: str | None = None,
) -> None:
    selected: dict[str, dict[str, Any]] = {}
    for row in rows:
        previous = selected.get(row["case"])
        if previous is None or row["concurrency"] > previous["concurrency"]:
            selected[row["case"]] = row
    data = sorted(selected.values(), key=lambda row: row[metric], reverse=True)
    width = 980
    left = 250
    right = 92
    top = 58
    row_height = 27
    height = max(180, top + len(data) * row_height + 44)
    plot_width = width - left - right
    transformed = [
        math.log10(max(row[metric], 0.01)) if log_scale else row[metric] for row in data
    ]
    maximum = max(transformed, default=1)
    minimum = min(transformed, default=0) if log_scale else 0
    span = max(maximum - minimum, 0.001)
    parts = [f'<text x="24" y="32" class="title">{html.escape(title)}</text>']
    for index, (row, value) in enumerate(zip(data, transformed)):
        y = top + index * row_height
        bar_width = max(2, (value - minimum) / span * plot_width)
        low_value = row.get(f"{metric}_min", row[metric])
        high_value = row.get(f"{metric}_max", row[metric])
        low_transformed = math.log10(max(low_value, 0.01)) if log_scale else low_value
        high_transformed = math.log10(max(high_value, 0.01)) if log_scale else high_value
        low_x = left + max(0, (low_transformed - minimum) / span * plot_width)
        high_x = left + max(0, (high_transformed - minimum) / span * plot_width)
        color = COLORS[index % len(COLORS)]
        label = html.escape(row["case"])
        metric_label = html.escape(f'{fmt(row[metric])} {unit}')
        parts.extend(
            [
                f'<text x="{left - 12}" y="{y + 16}" text-anchor="end" class="label">{label}</text>',
                f'<rect x="{left}" y="{y + 3}" width="{bar_width:.1f}" height="17" rx="4" fill="{color}"/>',
                f'<line x1="{low_x:.1f}" y1="{y + 11.5}" x2="{high_x:.1f}" y2="{y + 11.5}" '
                f'stroke="{INK}" stroke-width="1.2" opacity=".65"/>',
                f'<circle cx="{low_x:.1f}" cy="{y + 11.5}" r="2.1" fill="{INK}"/>',
                f'<circle cx="{high_x:.1f}" cy="{y + 11.5}" r="2.1" fill="{INK}"/>',
                f'<text x="{min(left + bar_width + 7, width - right + 4):.1f}" y="{y + 16}" class="small">{metric_label}</text>',
            ]
        )
    scale_note = "logarithmic scale · " if log_scale else ""
    concurrency = max((row["concurrency"] for row in data), default=0)
    chart_footer = footer or (
        f"{scale_note}bars show medians · whiskers show repetition range · "
        f"highest concurrency (up to {concurrency})"
    )
    parts.append(
        f'<text x="24" y="{height - 15}" class="small">'
        f'{html.escape(chart_footer)}</text>'
    )
    path.write_text(svg_document(width, height, "".join(parts)), encoding="utf-8")


def error_chart(path: Path, rows: list[dict[str, Any]]) -> None:
    error_rows = [row for row in rows if row["errors"]]
    if not error_rows:
        body = (
            '<text x="28" y="34" class="title">RPC reliability</text>'
            '<circle cx="53" cy="90" r="21" fill="#dcfce7"/>'
            '<path d="M43 90l7 7 14-17" fill="none" stroke="#15803d" stroke-width="5" '
            'stroke-linecap="round" stroke-linejoin="round"/>'
            '<text x="88" y="87" class="label" style="font-size:17px;font-weight:700">No RPC errors recorded</text>'
            '<text x="88" y="109" class="small">Across every measured repetition and concurrency</text>'
        )
        path.write_text(svg_document(980, 145, body), encoding="utf-8")
        return
    horizontal_chart(path, "RPC error rate", error_rows, "error_rate", "%")


def size_chart(path: Path, rows: list[dict[str, str]]) -> None:
    converted = [
        {
            "case": row.get("object", "unknown"),
            "concurrency": 0,
            "size_mib": number(row.get("bytes")) / 1024**2,
        }
        for row in rows
    ]
    horizontal_chart(
        path,
        "Database relation sizes",
        converted,
        "size_mib",
        "MiB",
        footer="PostgreSQL total relation sizes, including indexes and TOAST",
    )


def baseline_deltas(
    current: list[dict[str, Any]], baseline_path: Path | None
) -> list[dict[str, Any]]:
    if baseline_path is None:
        return []
    summary = baseline_path / "summary.tsv" if baseline_path.is_dir() else baseline_path
    old = {(row["case"], row["concurrency"]): row for row in aggregate(read_tsv(summary))}
    deltas = []
    for row in current:
        previous = old.get((row["case"], row["concurrency"]))
        if not previous or not previous["rps"]:
            continue
        deltas.append(
            {
                "case": row["case"],
                "concurrency": row["concurrency"],
                "rps_delta": (row["rps"] / previous["rps"] - 1) * 100,
                "p95_delta": (
                    (row["p95_ms"] / previous["p95_ms"] - 1) * 100
                    if previous["p95_ms"]
                    else 0
                ),
            }
        )
    return deltas


def typst_table(rows: list[dict[str, Any]]) -> str:
    selected: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["case"] not in selected or row["concurrency"] > selected[row["case"]]["concurrency"]:
            selected[row["case"]] = row
    values = sorted(selected.values(), key=lambda row: row["case"])
    cells = [
        "table.header([*Operation*], [*C*], [*RPS*], [*p50*], [*p95*], [*p99*], [*Errors*])"
    ]
    for row in values:
        cells.extend(
            [
                f"[{row['case'].replace('-', '‑')}]",
                f"[{row['concurrency']}]",
                f"[{fmt(row['rps'])}]",
                f"[{fmt(row['p50_ms'])} ms]",
                f"[{fmt(row['p95_ms'])} ms]",
                f"[{fmt(row['p99_ms'])} ms]",
                f"[{row['errors']}]",
            ]
        )
    return ",\n  ".join(cells)


def write_typst(
    result_dir: Path,
    kind: str,
    config: dict[str, Any],
    metadata: dict[str, Any],
    rows: list[dict[str, Any]],
    verification: dict[str, Any],
    sizes: list[dict[str, str]],
    load: list[dict[str, str]],
    deltas: list[dict[str, Any]],
) -> Path:
    title = "Enterprise Scale Benchmark" if kind == "enterprise" else "Full-Stack API Benchmark"
    total_requests = sum(row["ok"] + row["errors"] for row in rows)
    total_errors = sum(row["errors"] for row in rows)
    max_rps = max((row["rps"] for row in rows), default=0)
    repetitions = max((row["repetitions"] for row in rows), default=0)
    status = "PASS" if verification["failures"] == 0 and total_errors == 0 else "ATTENTION"
    status_color = "#15803d" if status == "PASS" else "#b91c1c"
    dirty_note = "dirty working tree" if metadata["git_dirty"] else "clean working tree"
    dataset = config.get("dataset", {})
    dataset_text = (
        f"{integer(dataset.get('total')):,} rows"
        if dataset
        else f"{integer(config.get('distributed_product_count')):,} distributed products"
    )
    methodology = (
        f"{repetitions} repetition(s), {config.get('duration', 'unknown')} per sample, "
        f"{config.get('warmup_requests', 0)} read warm-up requests excluded, "
        f"{config.get('connections', 'unknown')} connections"
    )
    comparison = "No baseline supplied."
    if deltas:
        regressions = [delta for delta in deltas if delta["rps_delta"] < -5]
        comparison = (
            f"{len(deltas)} configurations compared; "
            f"{len(regressions)} exceed a 5% throughput regression threshold."
        )

    table_content = typst_table(rows)
    source = f'''#set page(
  paper: "a4",
  margin: (x: 18mm, top: 19mm, bottom: 18mm),
  header: context [
    #set text(size: 7.5pt, fill: rgb("#64748b"))
    KOMP AC / PERFORMANCE ENGINEERING
    #h(1fr)
    {config.get("run_id", result_dir.name)}
  ],
  footer: context [
    #set text(size: 7.5pt, fill: rgb("#64748b"))
    Reproducible benchmark report
    #h(1fr)
    #counter(page).display("1")
  ],
)
#set text(font: "DejaVu Sans", size: 9pt, fill: rgb("#14213d"))
#set par(leading: 0.72em)
#set heading(numbering: none)
#show heading.where(level: 1): it => block(
  above: 16pt, below: 7pt,
  text(size: 15pt, weight: "semibold", fill: rgb("#14213d"), it.body),
)
#let accent = rgb("#2563eb")
#let muted = rgb("#64748b")
#let border = rgb("#dbe4ef")
#let card(body) = block(
  width: 100%, inset: 10pt, radius: 7pt,
  stroke: .7pt + border, fill: rgb("#f8fafc"), body,
)

#v(8mm)
#text(size: 8pt, weight: "bold", fill: accent)[KOMP AC]
#v(3mm)
#text(size: 25pt, weight: "bold")[{title}]
#v(2mm)
#text(size: 11pt, fill: muted)[Measured {metadata["generated_at_utc"]} · {metadata["git_commit"][:12]} · {dirty_note}]
#v(8mm)

#grid(
  columns: (1fr, 1fr, 1fr, 1fr),
  gutter: 7pt,
  card([#text(size: 7pt, fill: muted)[STATUS]\\
    #text(size: 14pt, weight: "bold", fill: rgb("{status_color}"))[{status}]]),
  card([#text(size: 7pt, fill: muted)[MEASURED REQUESTS]\\
    #text(size: 14pt, weight: "bold")[{total_requests:,}]]),
  card([#text(size: 7pt, fill: muted)[PEAK MEDIAN RPS]\\
    #text(size: 14pt, weight: "bold")[{fmt(max_rps)}]]),
  card([#text(size: 7pt, fill: muted)[DATASET]\\
    #text(size: 12pt, weight: "bold")[{dataset_text}]]),
)

= Executive summary

The suite measured {len(set(row["case"] for row in rows))} operations across
{len(set(row["concurrency"] for row in rows))} concurrency levels. Results are
reported as medians across repetitions; raw samples remain beside this report.
Correctness verification recorded {verification["passes"]} passing and
{verification["failures"]} failing checks. RPC measurements contained
{total_errors:,} errors.

#figure(image("charts/throughput.svg", width: 100%), caption: [Median throughput at the highest tested concurrency.])
#figure(image("charts/latency.svg", width: 100%), caption: [Median p95 latency; logarithmic scale highlights both fast and slow operations.])
#figure(image("charts/errors.svg", width: 100%), caption: [RPC reliability across measured samples.])

= Results

#set table(
  inset: (x: 5pt, y: 4pt),
  stroke: (x: none, y: .5pt + border),
  fill: (x, y) => if y == 0 {{ rgb("#eaf1ff") }} else if calc.even(y) {{ rgb("#f8fafc") }},
)
#table(
  columns: (2.2fr, .45fr, .72fr, .75fr, .75fr, .75fr, .55fr),
  align: (left, right, right, right, right, right, right),
  {table_content}
)

= Methodology

#card([
  *Sampling:* {methodology}\
  *Target:* isolated release server using a dedicated test database\
  *Statistics:* median of per-repetition ghz summaries; latency values are ghz percentiles\
  *Correctness:* database, index, RPC, and server-log checks run after load generation
])

This benchmark is an application-level load test, not a controlled scientific
experiment. Write cases are stateful and accumulate data during a run. For
publication-quality comparisons, use at least five repetitions, a longer
duration, an idle dedicated host, and the same database and binary configuration.

= Environment

#table(
  columns: (1.1fr, 3fr),
  [*Host*], [{metadata["host"]}],
  [*CPU*], [{metadata["cpu"]}],
  [*Logical CPUs*], [{metadata["logical_cpus"]}],
  [*Memory*], [{fmt(metadata["memory_bytes"] / 1024 ** 3)} GiB],
  [*OS / kernel*], [{metadata["os"]} / {metadata["kernel"]}],
  [*Rust*], [{metadata["rustc"]}],
  [*PostgreSQL*], [{metadata["postgresql"]}],
  [*ghz*], [{metadata["ghz"]}],
  [*Git revision*], [{metadata["git_commit"]} ({dirty_note})],
  [*Binary SHA-256*], [{metadata["server_binary_sha256"][:20]}… (full value in metadata.json)],
)

'''
    if sizes:
        source += '''
= Storage

#figure(image("charts/sizes.svg", width: 100%), caption: [Measured PostgreSQL relation sizes after loading and analysis.])
'''
    if load:
        load_rows = []
        for row in load:
            load_rows.extend(
                [
                    f"[{row.get('stage', '')}]",
                    f"[{integer(row.get('rows')):,}]",
                    f"[{fmt(number(row.get('elapsed_ms')))} ms]",
                    f"[{fmt(number(row.get('rows_per_second')))}]",
                ]
            )
        source += f'''
#table(
  columns: (1.5fr, 1fr, 1fr, 1fr),
  align: (left, right, right, right),
  table.header([*Load stage*], [*Rows*], [*Elapsed*], [*Rows/s*]),
  {", ".join(load_rows)}
)
'''
    source += f'''
= Baseline comparison

{comparison}

= Reproducibility and artifacts

The complete evidence bundle is `{result_dir.resolve()}`. It contains the raw
ghz JSON samples, unaggregated `summary.tsv`, verification output, server log,
run configuration, environment metadata, generated SVG charts, and this report.
Use the machine-readable files—not values extracted from the PDF—for automated
comparisons.
'''
    report_path = result_dir / "report.typ"
    report_path.write_text(source, encoding="utf-8")
    return report_path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_dir", type=Path)
    parser.add_argument("--kind", choices=("server", "enterprise"), required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--no-pdf", action="store_true")
    args = parser.parse_args()

    result_dir = args.result_dir.resolve()
    summary = read_tsv(result_dir / "summary.tsv")
    if not summary:
        print(f"No benchmark rows found in {result_dir / 'summary.tsv'}", file=sys.stderr)
        return 1

    config = read_json(args.config, {}) if args.config else read_json(result_dir / "config.json", {})
    if not config:
        config = infer_legacy_config(result_dir, args.kind, summary)
    rows = aggregate(summary)
    verification = verification_status(result_dir / "verification.tsv")
    if not verification["passes"] and not verification["failures"]:
        verification = verification_status(result_dir / "verification.txt")
    sizes = read_tsv(result_dir / "sizes.tsv")
    load = read_tsv(result_dir / "load.tsv")
    metadata = host_metadata(result_dir)
    deltas = baseline_deltas(rows, args.baseline)

    charts_dir = result_dir / "charts"
    charts_dir.mkdir(exist_ok=True)
    horizontal_chart(charts_dir / "throughput.svg", "Median throughput", rows, "rps", "req/s")
    horizontal_chart(
        charts_dir / "latency.svg",
        "Median p95 latency",
        rows,
        "p95_ms",
        "ms",
        log_scale=True,
    )
    error_chart(charts_dir / "errors.svg", rows)
    if sizes:
        size_chart(charts_dir / "sizes.svg", sizes)

    evidence = {
        "config": config,
        "metadata": metadata,
        "verification": verification,
        "aggregated_results": rows,
        "baseline_deltas": deltas,
    }
    (result_dir / "metadata.json").write_text(
        json.dumps(metadata, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (result_dir / "report-data.json").write_text(
        json.dumps(evidence, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    report_path = write_typst(
        result_dir,
        args.kind,
        config,
        metadata,
        rows,
        verification,
        sizes,
        load,
        deltas,
    )

    if args.no_pdf:
        print(f"Generated report source and charts in {result_dir}")
        return 0
    if shutil.which("typst") is None:
        print("Typst is not installed; report.typ and charts were generated, but not report.pdf.")
        return 0

    process = subprocess.run(
        ["typst", "compile", "--root", str(result_dir), str(report_path), str(result_dir / "report.pdf")],
        check=False,
    )
    if process.returncode:
        return process.returncode
    print(f"Generated professional benchmark report: {result_dir / 'report.pdf'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
