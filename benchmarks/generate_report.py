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


# One hue carries magnitude; red and green are reserved for status and never
# used as series colors. Status always ships with a label, never colour alone.
ACCENT = "#2563eb"
INK = "#0f2039"
MUTED = "#5a6b83"
FAINT = "#8593a6"
GRID = "#e4eaf2"
TRACK = "#f1f5f9"
BORDER = "#dde5ef"
SURFACE = "#f7f9fc"
GOOD = "#15803d"
CRITICAL = "#b91c1c"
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


def plural(count: int, word: str) -> str:
    return f"{count} {word}" if count == 1 else f"{count} {word}s"


def fmt_duration(milliseconds: float) -> str:
    if milliseconds >= 60_000:
        return f"{milliseconds / 60_000:.1f} min"
    if milliseconds >= 1_000:
        return f"{milliseconds / 1_000:.1f} s"
    return f"{milliseconds:.0f} ms"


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
        '<style>'
        'text{font-family:"Liberation Sans","DejaVu Sans",sans-serif}'
        f'.cat{{fill:{INK};font-size:12.5px}}'
        f'.val{{fill:{INK};font-size:12.5px;font-weight:600}}'
        f'.unit{{fill:{MUTED};font-size:11px}}'
        f'.tick{{fill:{FAINT};font-size:10.5px}}'
        '</style>'
        f"{body}</svg>"
    )


def nice_ticks(maximum: float, count: int = 5) -> list[float]:
    """Axis stops on 1/2/2.5/5 × 10^n so bars are read against round numbers."""
    if maximum <= 0:
        return [0.0, 1.0]
    magnitude = 10 ** math.floor(math.log10(maximum / count))
    step = next(
        magnitude * factor
        for factor in (1, 2, 2.5, 5, 10)
        if magnitude * factor >= maximum / count
    )
    ticks = [0.0]
    while ticks[-1] < maximum - step * 1e-9:
        ticks.append(ticks[-1] + step)
    return ticks


def decade_ticks(low: float, high: float) -> list[float]:
    start = math.floor(math.log10(max(low, 1e-3)))
    stop = math.ceil(math.log10(max(high, 10 ** (start + 1))))
    return [10.0**exponent for exponent in range(start, stop + 1)]


def horizontal_chart(
    path: Path,
    rows: list[dict[str, Any]],
    metric: str,
    unit: str,
    *,
    log_scale: bool = False,
    color: str = ACCENT,
) -> None:
    """Ranked magnitude chart: bars on a linear axis, dots on a logarithmic one.

    A bar drawn from a non-zero baseline lies about its ratios, so log-scaled
    metrics (latency spans decades) get position-encoded dots instead.
    """
    selected: dict[str, dict[str, Any]] = {}
    for row in rows:
        previous = selected.get(row["case"])
        if previous is None or row["concurrency"] > previous["concurrency"]:
            selected[row["case"]] = row
    data = sorted(selected.values(), key=lambda row: row[metric], reverse=True)

    width = 940
    left = 208
    value_column = 104
    top = 16
    row_height = 27
    axis_height = 26
    plot_width = width - left - value_column
    height = top + len(data) * row_height + axis_height

    values = [row[metric] for row in data]
    if log_scale:
        ticks = decade_ticks(min(values, default=1) * 0.9, max(values, default=1))
        low_bound, high_bound = math.log10(ticks[0]), math.log10(ticks[-1])
        project = lambda value: (  # noqa: E731
            math.log10(max(value, ticks[0] * 0.5)) - low_bound
        ) / max(high_bound - low_bound, 1e-9)
    else:
        ticks = nice_ticks(max(values, default=1))
        project = lambda value: value / max(ticks[-1], 1e-9)  # noqa: E731

    axis_y = top + len(data) * row_height + 2
    parts: list[str] = []
    for tick in ticks:
        x = left + project(tick) * plot_width
        parts.append(
            f'<line x1="{x:.1f}" y1="{top}" x2="{x:.1f}" y2="{axis_y}" '
            f'stroke="{GRID}" stroke-width="1"/>'
        )
        parts.append(
            f'<text x="{x:.1f}" y="{axis_y + 15}" text-anchor="middle" class="tick">'
            f'{html.escape(fmt(tick, 0 if tick >= 1 or tick == 0 else 2))}</text>'
        )

    for index, row in enumerate(data):
        y = top + index * row_height
        middle = y + row_height / 2
        end = left + project(row[metric]) * plot_width
        low = row.get(f"{metric}_min", row[metric])
        high = row.get(f"{metric}_max", row[metric])
        low_x = left + project(low) * plot_width
        high_x = left + project(high) * plot_width
        spread = high_x - low_x > 2.5

        if log_scale:
            parts.append(
                f'<line x1="{left}" y1="{middle:.1f}" x2="{end:.1f}" y2="{middle:.1f}" '
                f'stroke="{GRID}" stroke-width="1.5"/>'
            )
        else:
            parts.append(
                f'<rect x="{left}" y="{y + 5.5:.1f}" width="{plot_width}" height="16" '
                f'rx="4" fill="{TRACK}"/>'
            )
            parts.append(
                f'<rect x="{left}" y="{y + 5.5:.1f}" width="{max(end - left, 2.5):.1f}" '
                f'height="16" rx="4" fill="{color}"/>'
            )
        if spread:
            # Range whisker rides on a surface-coloured ring so it stays legible
            # where it overlaps the bar fill.
            parts.append(
                f'<line x1="{low_x:.1f}" y1="{middle:.1f}" x2="{high_x:.1f}" '
                f'y2="{middle:.1f}" stroke="{PAPER}" stroke-width="4" opacity=".85"/>'
            )
            parts.append(
                f'<line x1="{low_x:.1f}" y1="{middle:.1f}" x2="{high_x:.1f}" '
                f'y2="{middle:.1f}" stroke="{INK}" stroke-width="1.3"/>'
            )
            for cap in (low_x, high_x):
                parts.append(
                    f'<line x1="{cap:.1f}" y1="{middle - 4:.1f}" x2="{cap:.1f}" '
                    f'y2="{middle + 4:.1f}" stroke="{INK}" stroke-width="1.3"/>'
                )
        if log_scale:
            parts.append(
                f'<circle cx="{end:.1f}" cy="{middle:.1f}" r="5.5" fill="{color}" '
                f'stroke="{PAPER}" stroke-width="1.5"/>'
            )

        parts.append(
            f'<text x="{left - 14}" y="{middle + 4.5:.1f}" text-anchor="end" '
            f'class="cat">{html.escape(row["case"])}</text>'
        )
        parts.append(
            f'<text x="{width - 34}" y="{middle + 4.5:.1f}" text-anchor="end" '
            f'class="val">{html.escape(fmt(row[metric]))}</text>'
        )
        parts.append(
            f'<text x="{width - 30}" y="{middle + 4.5:.1f}" class="unit">'
            f'{html.escape(unit)}</text>'
        )

    parts.append(
        f'<line x1="{left}" y1="{axis_y}" x2="{left + plot_width}" y2="{axis_y}" '
        f'stroke="{BORDER}" stroke-width="1"/>'
    )
    path.write_text(svg_document(width, height, "".join(parts)), encoding="utf-8")


def error_chart(path: Path, rows: list[dict[str, Any]]) -> bool:
    """Draw the error-rate chart; return False when there is nothing to plot."""
    error_rows = [row for row in rows if row["errors"]]
    if not error_rows:
        return False
    horizontal_chart(path, error_rows, "error_rate", "%", color=CRITICAL)
    return True


def size_chart(path: Path, rows: list[dict[str, str]]) -> None:
    converted = [
        {
            "case": row.get("object", "unknown"),
            "concurrency": 0,
            "size_mib": number(row.get("bytes")) / 1024**2,
        }
        for row in rows
    ]
    horizontal_chart(path, converted, "size_mib", "MiB")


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


TYPST_PREAMBLE = r'''
#let ink = rgb("#0f2039")
#let muted = rgb("#5a6b83")
#let faint = rgb("#8593a6")
#let accent = rgb("#2563eb")
#let border = rgb("#dde5ef")
#let surface = rgb("#f7f9fc")
#let good = rgb("#15803d")
#let critical = rgb("#b91c1c")

// Liberation Sans and DejaVu Sans Mono are static faces; Typst cannot render the
// bold axis of variable fonts such as Noto Sans, which silently flattens weights.
#set text(font: ("Liberation Sans", "DejaVu Sans"), size: 9pt, fill: ink)
#set par(leading: 0.62em, justify: false, spacing: 0.95em)

#show heading.where(level: 1): it => block(above: 17pt, below: 8pt)[
  #grid(
    columns: (auto, 1fr),
    column-gutter: 9pt,
    align: horizon,
    text(size: 12.5pt, weight: "bold", fill: ink, it.body),
    line(length: 100%, stroke: 0.6pt + border),
  )
]
#show heading.where(level: 2): it => block(above: 13pt, below: 6pt, text(
  size: 8pt, weight: "bold", tracking: 0.09em, fill: muted, upper(it.body),
))

#set figure(gap: 9pt)
#show figure.caption: it => text(size: 7.8pt, fill: muted, it)

#let eyebrow(body) = text(
  size: 6.6pt, weight: "bold", tracking: 0.11em, fill: muted, upper(body),
)
#let mono(body) = text(font: "DejaVu Sans Mono", size: 7.6pt, body)

#let stat(label, value, unit: "", tint: surface, edge: border, tone: ink, size: 15pt) = block(
  width: 100%, height: 22mm, radius: 6pt, inset: (x: 9pt, y: 8pt),
  fill: tint, stroke: 0.6pt + edge,
)[
  #eyebrow(label)
  #v(1fr)
  #stack(
    dir: ttb,
    spacing: 3.5pt,
    text(size: size, weight: "bold", fill: tone, value),
    text(size: 7.2pt, fill: muted, unit),
  )
]

#let callout(body, tone: accent, tint: surface) = block(
  width: 100%, radius: 6pt, inset: (x: 11pt, y: 9pt), fill: tint,
  stroke: (left: 2.5pt + tone, rest: 0.6pt + border), body,
)

#let datatable(columns: (), align: auto, ..cells) = table(
  columns: columns,
  align: align,
  inset: (x: 6pt, y: 5.2pt),
  fill: (x, y) => if y != 0 and calc.odd(y) { surface } else { none },
  stroke: (x, y) => (
    bottom: if y == 0 { 0.9pt + ink } else { 0.4pt + border },
  ),
  ..cells,
)

#let field(body) = text(size: 8.4pt, weight: "semibold", fill: muted, body)
#let kvtable(..cells) = table(
  columns: (auto, 1fr),
  align: (left, left),
  inset: (left: 0pt, right: 9pt, y: 5pt),
  stroke: (x, y) => (bottom: 0.4pt + border),
  ..cells,
)

#let chart(source, caption) = figure(
  block(
    width: 100%, radius: 6pt, inset: (x: 7pt, y: 9pt),
    stroke: 0.6pt + border, image(source, width: 100%),
  ),
  caption: caption,
)
'''


def typst_table(rows: list[dict[str, Any]]) -> str:
    selected: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row["case"] not in selected or row["concurrency"] > selected[row["case"]]["concurrency"]:
            selected[row["case"]] = row
    # Same order as the throughput chart, so the two read as one story.
    values = sorted(selected.values(), key=lambda row: row["rps"], reverse=True)
    headers = ("Operation", "Conn.", "RPS", "p50 ms", "p95 ms", "p99 ms", "Errors")
    cells = [
        "table.header({})".format(
            ", ".join(f"[#field[{label}]]" for label in headers)
        )
    ]
    for row in values:
        errors = (
            f'[#text(fill: critical, weight: "semibold")[{row["errors"]:,}]]'
            if row["errors"]
            else f"[{row['errors']}]"
        )
        cells.extend(
            [
                f"[{row['case'].replace('-', '‑')}]",
                f"[{row['concurrency']}]",
                f"[{fmt(row['rps'])}]",
                f"[{fmt(row['p50_ms'])}]",
                f"[{fmt(row['p95_ms'])}]",
                f"[{fmt(row['p99_ms'])}]",
                errors,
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
    has_error_chart: bool,
) -> Path:
    title = "Enterprise Scale Benchmark" if kind == "enterprise" else "Full-Stack API Benchmark"
    total_requests = sum(row["ok"] + row["errors"] for row in rows)
    total_errors = sum(row["errors"] for row in rows)
    max_rps = max((row["rps"] for row in rows), default=0)
    repetitions = max((row["repetitions"] for row in rows), default=0)
    peak_concurrency = max((row["concurrency"] for row in rows), default=0)
    cases = len({row["case"] for row in rows})
    levels = len({row["concurrency"] for row in rows})
    clean = verification["failures"] == 0 and total_errors == 0
    status = "PASS" if clean else "ATTENTION"
    status_tone = "good" if clean else "critical"
    status_tint = "#f1faf3" if clean else "#fdf4f4"
    status_mark = "✓" if clean else "!"
    status_note = (
        plural(verification["passes"], "check") + " passed"
        if clean
        else ", ".join(
            note
            for note in (
                f"{verification['failures']} checks failed"
                if verification["failures"]
                else "",
                f"{total_errors:,} RPC errors" if total_errors else "",
            )
            if note
        )
    )
    dirty_note = "dirty working tree" if metadata["git_dirty"] else "clean working tree"
    measured_at = metadata["generated_at_utc"].replace("T", " ").replace("+00:00", " UTC")

    dataset = config.get("dataset", {})
    distributed = integer(config.get("distributed_product_count"))
    if dataset:
        dataset_label, dataset_value, dataset_unit = (
            "Dataset",
            f"{integer(dataset.get('total')):,}",
            "rows loaded",
        )
    elif distributed:
        dataset_label, dataset_value, dataset_unit = (
            "Dataset",
            f"{distributed:,}",
            "distributed products",
        )
    else:
        dataset_label, dataset_value, dataset_unit = (
            "Coverage",
            str(cases),
            "operations measured",
        )

    comparison = "No baseline supplied — this run stands on its own."
    if deltas:
        regressions = [delta for delta in deltas if delta["rps_delta"] < -5]
        comparison = (
            f"{len(deltas)} configurations compared; "
            f"{len(regressions)} exceed a 5% throughput regression threshold."
        )

    table_content = typst_table(rows)
    source = TYPST_PREAMBLE + f'''
#set page(
  paper: "a4",
  margin: (x: 19mm, top: 17mm, bottom: 16mm),
  header: context [
    #set text(size: 7pt, fill: faint, tracking: 0.08em)
    #if counter(page).get().first() > 1 [
      #block(width: 100%, inset: (bottom: 4pt), stroke: (bottom: 0.5pt + border))[
        {title.upper()} #h(1fr) RUN {config.get("run_id", result_dir.name)}
      ]
    ]
  ],
  footer: context [
    #set text(size: 7pt, fill: faint)
    #block(width: 100%, inset: (top: 4pt), stroke: (top: 0.5pt + border))[
      Reproducible benchmark report #h(1fr)
      #counter(page).display("1 / 1", both: true)
    ]
  ],
)

#eyebrow[Komp AC · Performance engineering]
#v(4.5mm)
#text(size: 23pt, weight: "bold")[{title}]
#v(3mm)
#text(size: 9.5pt, fill: muted)[
  Measured {measured_at} · commit #mono[{metadata["git_commit"][:12]}] · {dirty_note}
]
#v(3.5mm)
#grid(
  columns: (26mm, 1fr),
  line(length: 100%, stroke: 1.4pt + accent),
  line(length: 100%, stroke: 0.6pt + border),
)
#v(6mm)

#grid(
  columns: (1fr, 1fr, 1fr, 1fr),
  gutter: 7pt,
  stat("Verification", "{status_mark} {status}", unit: "{status_note}",
    size: 13pt, tone: {status_tone}, tint: rgb("{status_tint}"),
    edge: {status_tone}.lighten(65%)),
  stat("Measured requests", "{total_requests:,}", unit: "RPC calls"),
  stat("Peak median", "{fmt(max_rps)}", unit: "requests / second"),
  stat("{dataset_label}", "{dataset_value}", unit: "{dataset_unit}"),
)

= Executive summary

The suite measured {cases} operations across {levels} concurrency levels, up to
{peak_concurrency} concurrent connections. Every figure is the median of
{plural(repetitions, 'repetition')}; raw per-sample data remains beside this report.
Correctness verification recorded {verification["passes"]} passing and
{verification["failures"]} failing checks, and the RPC layer returned
{total_errors:,} errors across {total_requests:,} measured requests.
'''

    if verification["failed_checks"]:
        failed = ", ".join(verification["failed_checks"][:8])
        if len(verification["failed_checks"]) > 8:
            failed += f", and {len(verification['failed_checks']) - 8} more"
        source += f'''
#callout(tone: critical, tint: rgb("#fdf4f4"))[
  #text(weight: "bold", fill: critical)[Failing correctness checks]
  #linebreak()
  #text(fill: muted)[{failed}]
]
'''

    source += f'''
#chart("charts/throughput.svg", [
  *Median throughput* at the highest tested concurrency (C = {peak_concurrency}).
  Whiskers span the observed range across repetitions.
])

#chart("charts/latency.svg", [
  *Median p95 latency* on a logarithmic axis. Position encodes the value — bars are
  deliberately not used, because this axis does not start at zero.
])
'''

    if has_error_chart:
        source += '''
#chart("charts/errors.svg", [
  *RPC error rate* for the operations that returned errors. Operations without
  errors are omitted.
])
'''
    else:
        source += '''
#callout(tone: good, tint: rgb("#f1faf3"))[
  #text(weight: "bold", fill: good)[✓ No RPC errors recorded]
  #linebreak()
  #text(fill: muted)[Across every measured repetition and concurrency level.]
]
'''

    source += f'''
= Results

#datatable(
  columns: (2.3fr, .6fr, .8fr, .8fr, .8fr, .8fr, .7fr),
  align: (left, right, right, right, right, right, right),
  {table_content}
)

#text(size: 7.8pt, fill: muted)[
  Medians at the highest tested concurrency per operation. Latency percentiles are
  reported by ghz on the client side.
]

#block(breakable: false)[
= Methodology

#kvtable(
  [#field[Sampling]], [{plural(repetitions, "repetition")} of {config.get("duration", "unknown")} per sample, {config.get("connections", "unknown")} connections, {config.get("warmup_requests", 0)} warm-up requests excluded],
  [#field[Target]], [Isolated release server against a dedicated test database],
  [#field[Statistics]], [Median of per-repetition ghz summaries; latency values are ghz percentiles],
  [#field[Correctness]], [Database, index, RPC, and server-log checks run after load generation],
)

#v(3mm)
#text(size: 8.2pt, fill: muted)[
  This benchmark is an application-level load test, not a controlled scientific
  experiment. Write cases are stateful and accumulate data during a run. For
  publication-quality comparisons, use at least five repetitions, a longer duration,
  an idle dedicated host, and the same database and binary configuration.
]
]

#block(breakable: false)[
= Environment

#kvtable(
  [#field[Host]], [{metadata["host"]}],
  [#field[CPU]], [{metadata["cpu"]} · {metadata["logical_cpus"]} logical cores],
  [#field[Memory]], [{fmt(metadata["memory_bytes"] / 1024 ** 3)} GiB],
  [#field[OS / kernel]], [{metadata["os"]} / {metadata["kernel"]}],
  [#field[Toolchain]], [{metadata["rustc"]}],
  [#field[Database]], [{metadata["postgresql"]}],
  [#field[Load generator]], [ghz {metadata["ghz"]}],
  [#field[Git revision]], [#mono[{metadata["git_commit"]}] ({dirty_note})],
  [#field[Binary SHA-256]], [#mono[{metadata["server_binary_sha256"][:24]}…] (full value in #mono[metadata.json])],
)
]
'''

    if sizes:
        source += '''
= Storage

#chart("charts/sizes.svg", [
  *PostgreSQL total relation sizes* after loading and analysis, including indexes
  and TOAST.
])
'''

    if load:
        load_rows = []
        for row in load:
            load_rows.extend(
                [
                    f"[{row.get('stage', '')}]",
                    f"[{integer(row.get('rows')):,}]",
                    f"[{fmt_duration(number(row.get('elapsed_ms')))}]",
                    f"[{fmt(number(row.get('rows_per_second')))}]",
                ]
            )
        headers = ("Load stage", "Rows", "Elapsed", "Rows/s")
        header_cells = ", ".join(f"[#field[{label}]]" for label in headers)
        source += f'''
== Data load

#datatable(
  columns: (1.6fr, 1fr, 1fr, 1fr),
  align: (left, right, right, right),
  table.header({header_cells}),
  {", ".join(load_rows)}
)
'''

    source += f'''
= Baseline comparison

{comparison}

= Reproducibility and artifacts

The complete evidence bundle is:

#block(inset: (y: 3pt))[#mono[{result_dir.resolve()}]]

It contains the raw ghz JSON samples, the unaggregated #mono[summary.tsv],
verification output, server log, run configuration, environment metadata, the
generated SVG charts, and this report. Use the machine-readable files — not values
extracted from this PDF — for automated comparisons.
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
    horizontal_chart(charts_dir / "throughput.svg", rows, "rps", "req/s")
    horizontal_chart(charts_dir / "latency.svg", rows, "p95_ms", "ms", log_scale=True)
    has_error_chart = error_chart(charts_dir / "errors.svg", rows)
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
        has_error_chart,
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
