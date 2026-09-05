"""Compact Typst reports derived exclusively from saved measurements."""

import json
from pathlib import Path


def literal(value):
    return json.dumps(str(value), ensure_ascii=False)


def render_typst(directory, metadata, results, completed):
    directory = Path(directory)
    config = metadata['config']
    rows = [(trial, row) for trial in results for row in trial['rows']]
    errors = sum(row['errors'] for _, row in rows)
    passed = sum(bool(trial['passed']) for trial in results)
    parts = [
        '#set page(paper: "a4", flipped: true, margin: 16mm, numbering: "1")',
        '#set text(font: "DejaVu Sans", size: 10pt, fill: rgb("#172033"))',
        '#set par(leading: 0.65em)',
        '#set heading(numbering: none)',
        '#show heading.where(level: 1): set text(size: 25pt, fill: rgb("#174c80"))',
        '#show heading.where(level: 2): set text(size: 15pt)',
        '= Server benchmark results',
        '#text(size: 10pt, fill: rgb("#526070"), ' + literal(metadata['started_at'] + ' | ' + directory.name) + ')',
    ]
    state = 'COMPLETED' if completed else 'INCOMPLETE RUN — partial measurements only'
    summary = f"{state}   |   {passed}/{len(results)} recorded trials passed   |   {errors:,} RPC errors in timed measurements"
    parts.append('#block(width: 100%, inset: 10pt, fill: rgb("#eef3f8"), radius: 4pt)[#text(weight: "bold", '
                 + literal(summary) + ')]')
    parts.append('#text(' + literal(f"{config.get('duration', '?')} seconds measured per case; "
                                    f"{config.get('warmup', '?')} seconds warm-up; "
                                    f"{config['repetitions']} repetition(s). Setup and verification are excluded.") + ')')
    parts.append('== Endpoint measurements')
    parts.append('Each row is one operation in one measurement window. Latencies are milliseconds. '
                 'Throughput counts successful responses only. Independent endpoint rates must not be added together.')
    headers = ['Operation', 'Workers', 'OK RPC/s', 'Mean', 'p50', 'p95', 'p99', 'Errors', 'Result']
    cells = []
    for trial, row in rows:
        average = row.get('average_ms')
        raw_path = directory / trial['directory'] / row['raw_file']
        if average is None and raw_path.exists():
            raw = json.loads(raw_path.read_text())
            average = float(raw['average']) / 1e6 if 'average' in raw else None
        verdict = 'PASS' if trial['passed'] and row.get('passed', True) else 'FAIL'
        values = [row['case'] + (' / ' + row['phase'] if row['phase'] != 'window-1' else ''),
                  row['concurrency'], f"{row['successful_rps']:,.1f}",
                  *[f'{value:.2f}' if value is not None else '—'
                    for value in (average, row['p50_ms'], row['p95_ms'], row['p99_ms'])],
                  row['errors'], verdict]
        cells.extend(literal(value) for value in values)
    if cells:
        parts.append('#table(columns: (2.5fr, 0.8fr, 1.1fr, 0.8fr, 0.8fr, 0.8fr, 0.8fr, 0.7fr, 0.8fr), '
                     'align: (left, right, right, right, right, right, right, right, center), '
                     'inset: (x: 6pt, y: 6pt), stroke: 0.3pt + rgb("#d5dde5"), '
                     'fill: (x, y) => if y == 0 { rgb("#dbe8f4") } else if calc.odd(y) { rgb("#f4f7fa") } else { white },\n'
                     'table.header(' + ', '.join(literal(value) for value in headers) + '),\n'
                     + ',\n'.join(cells) + ')')
    else:
        parts.append('No timed measurements were produced.')
    for trial in results:
        if trial['error']:
            failure_file = directory / trial['directory'] / 'command-failure.json'
            detail = json.loads(failure_file.read_text()).get('output', '').strip() if failure_file.exists() else trial['error']
            operation = ', '.join(trial.get('cases', [])) or trial['directory']
            parts.append('#block(width: 100%, inset: 10pt, fill: rgb("#fff0ed"))['
                         '#text(weight: "bold", ' + literal('FAILED: ' + operation) + ')\n\n#text('
                         + literal(detail[:1200]) + ')]')
    parts.extend(['#pagebreak()', '= How to read these results',
                  '== Load and acceptance',
                  'Controlled traffic sends a fixed 40/30/20/10 mix of reads, searches, linked inserts and customer inserts. '
                  'The per-API heavy suite tests endpoints independently with the same concurrency and timings. '
                  'Unpaced workers send the next request after the previous response; slow responses reduce arrival rate.',
                  '#text(' + literal(f"Configured limits: p95 ≤ {config.get('p95_ms', '?')} ms; "
                                     f"p99 ≤ {config.get('p99_ms', '?')} ms. PASS also requires zero RPC errors and the applicable integrity checks.") + ')',
                  'Mean is average latency. p95 and p99 describe the slowest tail of responses; they are not averages. '
                  'A short single run is an observation at the tested load, not proof of maximum capacity or production performance.',
                  '== Fixture and verification',
                  'Fixtures are loaded through gRPC. With shared fixtures, writes grow the dataset between cases; '
                  'starting-counts.json records the state before each case. Integrity is checked after write groups and at the end. '
                  'A partial run does not establish final integrity for unfinished groups. No frontend or remote network is measured.'])
    initial = next((directory / trial['directory'] / 'fixture.json' for trial in results
                    if (directory / trial['directory'] / 'fixture.json').exists()), None)
    if initial:
        counts = json.loads(initial.read_text())['rows']
        parts.append('#text(' + literal('Initial dataset: ' + '; '.join(f'{name}: {count:,}' for name, count in counts.items())) + ')')
    parts.append('== Environment')
    cpu = next((line.split(':', 1)[1].strip() for line in metadata.get('cpu_model', '').splitlines()
                if line.startswith('Model name:')), 'not recorded')
    for label, value in [('CPU', cpu), ('Allocated logical CPUs', metadata.get('allowed_cpus', 'not recorded')),
                         ('Server features', metadata.get('features_declared', 'not recorded')),
                         ('Source revision', metadata.get('source_revision_at_run', 'not recorded'))]:
        parts.append('#text(' + literal(f'{label}: {value}') + ')')
    parts.append('The server, database and generators share host resources. Exact binary hash, memory limits, '
                 'database settings and source state are recorded in metadata.json. Binary/source correspondence is not attested.')
    parts.append('== Scope and evidence')
    for limitation in metadata['limitations']:
        parts.append('#text(size: 9pt, ' + literal(limitation) + ')')
    parts.append('Raw per-request measurements, fixture policies, integrity results and diagnostics accompany this PDF. '
                 'Detailed execution output is in runner.log. Failed measurements are retained, not hidden.')
    (directory / 'report.typ').write_text('\n\n'.join(parts) + '\n')
