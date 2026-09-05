"""Standalone Typst reports derived only from saved benchmark evidence."""

from collections import defaultdict
import json
from pathlib import Path


def literal(value):
    return json.dumps(str(value), ensure_ascii=False)


def render_typst(directory, metadata, results, completed):
    directory = Path(directory)
    parts = ['#set page(paper: "a4", margin: 18mm)', '#set text(size: 10pt)',
             '= Server performance measurements',
             '#text(' + literal('Recorded ' + metadata['started_at']) + ')',
             '#text(' + literal('Completed run' if completed else 'Incomplete run: partial evidence only') + ')',
             '== What we measured',
             'Authenticated gRPC calls to the server crate, including authorization, validation, database work, '
             'and response transport. Fixture creation and integrity verification also use public gRPC APIs. '
             'Setup and verification are outside the timed workload. No frontend rendering or remote network is measured.',
             'Controlled mixed traffic uses 40% customer reads, 30% indexed searches, 20% linked line inserts, '
             'and 10% customer inserts at a specified request rate. The per-API heavy suite tests each operation independently '
             'with identical concurrency and timing settings. Heavy traffic has no rate cap: each worker '
             'sends another request after its previous response. Its actual operation mix depends on operation speed.',
             '== Results and achievements']
    for trial in results:
        parts.append('#heading(level: 2, ' + literal(f"{trial['suite']} / {trial['size']} / trial {trial['repetition']}") + ')')
        parts.append('#text(' + literal('PASS: configured latency, RPC and integrity checks passed.' if trial['passed']
                                       else 'FAIL: this trial did not pass all checks; measurements remain observations.') + ')')
        if trial['error']:
            parts.append('#text(' + literal(trial['error']) + ')')
        fixture_path = directory / trial['directory'] / 'fixture.json'
        if fixture_path.exists():
            fixture = json.loads(fixture_path.read_text())
            parts.append('#text(' + literal('Starting fixture rows: ' + json.dumps(fixture['rows'])) + ')')
        policy = directory / trial['directory'] / 'fixture-policy.json'
        if policy.exists():
            value = json.loads(policy.read_text())
            parts.append('#text(' + literal('Fixture reused across cases: ' + str(value['shared'])
                                           + '. Starting counts: ' + json.dumps(value['starting_rows'])) + ')')
        phases = defaultdict(list)
        for row in trial['rows']:
            phases[row['phase']].append(row)
        for phase, rows in phases.items():
            span = max(row['launch_offset_s'] + row['elapsed_s'] for row in rows)
            ok = sum(row['ok'] for row in rows)
            errors = sum(row['errors'] for row in rows)
            rate = ok / span if span > 0 else 0
            workers = sum(row['concurrency'] for row in rows)
            parts.append('#heading(level: 3, ' + literal(phase) + ')')
            parts.append('#text(' + literal(
                f"{ok:,} successful requests, {errors:,} RPC errors over {span:.3f} seconds including launch offsets and drain. "
                f"Achieved aggregate throughput: {rate:.2f} successful RPC/s ({rate * 60:,.0f} per minute). "
                f"Configured workers across operations: {workers}. "
                + (f"Requested total rate: {trial['rate']} RPC/s." if trial['rate'] else 'No request-rate cap.')) + ')')
            cells = ['Operation', 'OK RPC/s', 'Mean ms', 'p50 ms', 'p95 ms', 'p99 ms', 'Errors']
            for row in rows:
                average = row.get('average_ms')
                raw_path = directory / trial['directory'] / row['raw_file']
                if average is None and raw_path.exists():
                    raw = json.loads(raw_path.read_text())
                    average = float(raw['average']) / 1e6 if 'average' in raw else None
                cells.extend([row['case'], f"{row['successful_rps']:.2f}",
                              *[f'{value:.2f}' if value is not None else 'unavailable'
                                for value in (average, row['p50_ms'], row['p95_ms'], row['p99_ms'])], str(row['errors'])])
            parts.append('#table(columns: (2fr, 1fr, 1fr, 1fr, 1fr, 1fr, 1fr), inset: 5pt,\n'
                         + ',\n'.join(literal(cell) for cell in cells) + ')')
        verification = directory / trial['directory'] / 'verification.json'
        if verification.exists():
            value = json.loads(verification.read_text())
            parts.append('#text(' + literal('Last saved integrity verification: ' + ('passed' if value['passed'] else 'failed')
                                           + '. Final row counts: ' + json.dumps(value['actual'])) + ')')
    config = metadata['config']
    parts.extend(['== Method and interpretation',
                  '#text(' + literal(f"Warm-up: {config.get('warmup', 'unavailable')} s; measurement window: "
                                     f"{config.get('duration', 'unavailable')} s; repetitions: {config['repetitions']}. "
                                     f"Latency thresholds: p95 {config.get('p95_ms', 'unavailable')} ms; "
                                     f"p99 {config.get('p99_ms', 'unavailable')} ms.") + ')',
                  'Each percentile describes one operation in one measurement window. They are not pooled percentiles. '
                  'Throughput excludes failed RPCs. A single run demonstrates observed behavior at its tested load, '
                  'not repeatability, an absolute capacity limit, a concurrent-user count, or a production guarantee. '
                  'Unpaced load is a closed-loop test: slow responses reduce the rate at which workers send new requests.',
                  '== Hardware and provenance'])
    cpu = next((line.split(':', 1)[1].strip() for line in metadata.get('cpu_model', '').splitlines()
                if line.startswith('Model name:')), 'unavailable')
    for label, value in [('CPU', cpu), ('Benchmark CPUs', metadata.get('allowed_cpus')),
                         ('Memory limit bytes', metadata.get('memory_max_bytes')),
                         ('Declared server features', metadata.get('features_declared')),
                         ('Server binary SHA-256', metadata.get('binary_sha256')),
                         ('Source revision at run', metadata.get('source_revision_at_run')),
                         ('Source dirty at run', metadata.get('source_dirty_at_run')),
                         ('PostgreSQL configuration', metadata.get('postgres_config'))]:
        parts.append('#text(' + literal(f'{label}: {value}') + ')')
    parts.append('== Limitations')
    for limitation in metadata['limitations']:
        parts.append('#text(' + literal(limitation) + ')')
    parts.append('The server, database and generator share the recorded host resource allocation. '
                 'Source state and binary hash are recorded separately; their correspondence is not attested. '
                 'The accompanying JSON timings, resource samples and verification files are the evidence for these results.')
    (directory / 'report.typ').write_text('\n\n'.join(parts) + '\n')
