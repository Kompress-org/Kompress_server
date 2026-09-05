"""Artifact-free coverage for controlled/heavy plans and Typst evidence."""

import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

from run import jobs, parser
from report_typst import literal, render_typst
from test_benchmarks import TemporaryTest, raw_sample
from measurement import measure
from runtime import json_write
from types import SimpleNamespace
import io


class ModeTests(unittest.TestCase):
    def test_presets_keep_controlled_mix_and_test_heavy_apis_independently(self):
        root = Path(__file__).resolve().parents[1]
        for mode in ('controlled', 'heavy'):
            captured = []
            execute = runpy.run_path
            with patch('sys.argv', ['run.py', '--features', 'full', '--execute']), \
                 patch('runpy.run_path', side_effect=lambda *args, **kwargs: captured.extend(__import__('sys').argv[1:])):
                execute(str(root / mode / 'run.py'), run_name='__main__')
            args = parser().parse_args(captured)
            plan = jobs(args)
            self.assertEqual(args.repetitions, 1)
            if mode == 'controlled':
                self.assertEqual(len(plan), 1)
                self.assertEqual(len(plan[0]['cases']), 4)
                self.assertEqual(args.duration, 240)
                self.assertEqual(plan[0]['rate'], 200)
            else:
                from suites import SUITES
                names = SUITES['heavy'].cases
                self.assertEqual(len(plan), len(names))
                self.assertEqual(args.duration, 10)
                self.assertEqual(args.warmup, 3)
                self.assertFalse(args.fresh_fixtures)
                self.assertTrue(all(job['rate'] is None and len(job['cases']) == 1 for job in plan))
                for name in names:
                    self.assertEqual([job['concurrency'] for job in plan if job['cases'] == [name]], [128])


class EvidenceTests(TemporaryTest):
    def test_heavy_measurement_is_unpaced_and_keeps_latency_failures(self):
        from suites import cases, SIZES
        selected = list(cases(SIZES['small'], 42, {}, 1)[name] for name in
                        ('customer-read', 'sql-indexed', 'line-insert', 'customer-insert'))
        commands = []
        def spawn(command, name):
            commands.append(command)
            json_write(Path(command[command.index('--output') + 1]), {**raw_sample(), 'average': 15000000})
            return SimpleNamespace(returncode=0), io.StringIO('')
        runtime = SimpleNamespace(work=self.directory, output=self.directory, target='localhost:50052',
                                  stage=lambda message, **kwargs: None, spawn=spawn, wait=lambda processes, timeout: None,
                                  save=lambda name, value: None)
        fixture = SimpleNamespace(runtime=runtime, tokens={'data': 'secret'},
                                  account=lambda case, count: None, verify=lambda: None)
        with patch('measurement.api_snapshot', return_value={}):
            rows = measure(fixture, selected, parser().parse_args(['--p95-ms', '1']), 'window-1', 240, concurrency=32)
        self.assertEqual(len(commands), 4)
        self.assertTrue(all('--rps' not in command and '--async' not in command for command in commands))
        self.assertTrue(all(row['average_ms'] == 15 and not row['passed'] for row in rows))

    def test_typst_reports_failures_and_escapes_saved_text(self):
        metadata = {'started_at': 'saved-time', 'config': {'repetitions': 1}, 'limitations': ['#include "secret"']}
        row = {'case': 'customer-read', 'phase': 'window-1', 'ok': 90, 'errors': 10,
               'elapsed_s': 10, 'launch_offset_s': 2, 'concurrency': 128, 'successful_rps': 9,
               'average_ms': 5, 'p50_ms': 3, 'p95_ms': 20, 'p99_ms': 30, 'raw_file': 'raw.json'}
        trial = {'suite': 'heavy', 'size': 'small', 'repetition': 1, 'directory': 'trial',
                 'passed': False, 'error': 'integrity failed', 'rate': None, 'rows': [row]}
        render_typst(self.directory, metadata, [trial], False)
        source = (self.directory / 'report.typ').read_text()
        self.assertIn(literal('9.0'), source)
        self.assertIn('table.header(', source)
        self.assertIn('10 RPC errors', source)
        self.assertIn('INCOMPLETE RUN', source)
        self.assertIn('FAILED:', source)
        self.assertIn('#text(size: 9pt, ' + literal(metadata['limitations'][0]) + ')', source)
        self.assertNotIn('PASS:', source)


class ProgressTests(unittest.TestCase):
    def test_phase_bar_and_remaining_time(self):
        from progress import status_text
        status = {'state': 'running', 'phase_started_at': 100, 'updated_at': 160,
                  'started_at': 100, 'phase_duration_s': 240}
        with patch('progress.time.time', return_value=160):
            text = status_text(status)
        self.assertIn('[#####---------------] 25%', text)
        self.assertIn('phase remaining ~3:00', text)
        status['updated_at'] = 345
        with patch('progress.time.time', return_value=345):
            text = status_text(status)
        self.assertIn('100%', text)
        self.assertIn('waiting for outstanding requests', text)
        status['updated_at'] = 0
        with patch('progress.time.time', return_value=345):
            text = status_text(status)
        self.assertIn('STALE', text)
        self.assertNotIn('phase remaining', text)


class ProgressStateTests(TemporaryTest):
    def test_next_stage_clears_old_timer_but_resource_updates_preserve_it(self):
        from progress import write_status, status_text
        write_status(self.directory, state='running', phase='measurement', phase_duration_s=240,
                     phase_started_at=100)
        status = write_status(self.directory, resources={})
        self.assertEqual(status['phase_duration_s'], 240)
        status = write_status(self.directory, phase='Verifying integrity')
        self.assertIsNone(status['phase_duration_s'])
        self.assertIn('phase ETA unknown', status_text(status))


class PdfTests(TemporaryTest):
    def test_pdf_compiler_publishes_only_successful_output_and_saves_diagnostics(self):
        from report import compile_pdf
        def compile(command, **kwargs):
            Path(command[-1]).write_bytes(b"%PDF-test")
            kwargs['stdout'].write('compiler diagnostic')
            return SimpleNamespace(returncode=0)
        with patch('subprocess.run', side_effect=compile):
            result = compile_pdf(self.directory)
        self.assertEqual(result.read_bytes(), b'%PDF-test')
        self.assertIn('compiler diagnostic', (self.directory / 'typst.log').read_text())
        with patch('subprocess.run', return_value=SimpleNamespace(returncode=1)):
            with self.assertRaisesRegex(RuntimeError, 'PDF compilation failed'):
                compile_pdf(self.directory)
        self.assertFalse((self.directory / 'report.pending.pdf').exists())


class CompactTests(unittest.TestCase):
    def test_terminal_updates_replace_one_line_without_log_spam(self):
        from progress import display_progress
        output = io.StringIO()
        output.isatty = lambda: True
        status = {'state': 'running', 'phase': 'measurement', 'trial': 2, 'trials': 64,
                  'phase_started_at': 100, 'updated_at': 160, 'phase_duration_s': 240}
        with patch('progress.sys.stderr', output), patch('progress.time.time', return_value=160):
            display_progress(status)
            display_progress(status)
        self.assertEqual(output.getvalue().count('\r\x1b[2K'), 2)
        self.assertNotIn('\n', output.getvalue())
        self.assertIn('3:00 left', output.getvalue())
        output.seek(0)
        output.truncate(0)
        output.isatty = lambda: False
        with patch('progress.sys.stderr', output):
            display_progress(status)
        self.assertEqual(output.getvalue(), '')


class CombinedWriteTests(unittest.TestCase):
    def test_order_line_cases_combine_links_money_and_quantity_effects(self):
        from fixtures import Fixture
        from suites import cases, SIZES
        scripts = []
        def rpc(method, data, token):
            if method.endswith('/Login'):
                return {'accessToken': 'token'}
            if method.endswith('/GetTableCatalog'):
                return {'tables': [{'name': name, 'id': str(i)} for i, name in enumerate(
                    ('calculated_lines', 'deliveries', 'order_lines'), 1)]}
            if method.endswith('/PostTableScript'):
                scripts.append(data)
            return {}
        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=lambda message: None), SIZES['small'])
        with patch.object(fixture, 'load'), patch.object(fixture, 'prepare_journal'), patch.object(fixture, 'verify'):
            fixture.prepare()
        self.assertEqual({script['targetColumn'] for script in scripts if script['tableDefinitionId'] == '3'},
                         {'line_total', 'processed'})
        catalog = cases(SIZES['small'], 42, {}, 1)
        for name in ('order-line-hot', 'order-line-distributed'):
            case = catalog[name]
            self.assertEqual(case.table, 'order_lines')
            self.assertEqual(case.data['data']['processed'], 2)
            self.assertEqual(case.data['data']['line_total'], '39.98')
            self.assertEqual(case.data['data']['order'], '1')
        self.assertEqual(catalog['order-line-hot'].data['data']['product'], '1')
        self.assertIn('{{', catalog['order-line-distributed'].data['data']['product'])


class SharedFixtureTests(TemporaryTest):
    def test_heavy_reuses_fixture_and_verifies_at_write_group_end(self):
        from run import execute_worker
        from suites import SIZES
        worker = self.directory / 'worker'
        worker.mkdir()
        output = self.directory / 'output'
        output.mkdir()
        (self.directory / 'memory.max').write_text('1000000000')
        args = parser().parse_args(['--suite', 'heavy', '--features', 'full'])
        args.worker, args.output = worker, output
        events = []
        class Runtime:
            def __init__(self, args, work, output):
                self.work, self.output = work, output
                output.mkdir()
            def start(self): events.append('start')
            def close(self): events.append('close')
            def save_logs(self): pass
            def save(self, name, value): json_write(self.output / name, value)
        class Fixture:
            def __init__(self, runtime, size):
                self.runtime, self.size = runtime, size
                self.table_ids, self.journal_id = {}, 1
                self.expected = dict(size)
            def prepare(self): events.append('prepare')
            def rpc(self, *args): return {}
            def verify(self): events.append('verify')
        plan = [{'suite': 'heavy', 'size': 'small', 'repetition': 1, 'rate': None,
                 'concurrency': 128, 'cases': [name]} for name in ('customer-read', 'customer-insert', 'line-insert')]
        def measure(fixture, selected, args, label, *values, **options):
            self.assertFalse(options['verify'])
            for case in selected:
                if case.table:
                    fixture.expected[case.table] += 1
            return [{'passed': True}]
        with patch('run.cgroup_path', return_value=self.directory), patch('run.jobs', return_value=plan), \
             patch('run.Runtime', Runtime), patch('run.Fixture', Fixture), \
             patch('run.preflight') as preflight, patch('run.measure', side_effect=measure), \
             patch('report.render'), patch('builtins.print'):
            self.assertEqual(execute_worker(args), 0)
        self.assertEqual(events, ['start', 'prepare', 'verify', 'close'])
        self.assertTrue(all(call.kwargs == {'verify': False} for call in preflight.call_args_list))
        last = json.loads((output / '0003-heavy-small-r1/starting-counts.json').read_text())
        self.assertEqual(last['customers'], SIZES['small']['customers'] + 2)
        self.assertEqual(list(worker.iterdir()), [])


class NavigationTests(unittest.TestCase):
    def test_first_row_uses_explicit_position_mode(self):
        from suites import cases, SIZES
        request = cases(SIZES['small'], 42, {}, 1)['table-first-row'].data
        self.assertEqual(request['position'], 1)
        self.assertEqual(request['navigationMode'], 'ROW_NAVIGATION_MODE_POSITION')
        self.assertNotIn('recordId', request)


class DescriptorTests(TemporaryTest):
    def test_commands_release_logs_and_prune_finished_processes(self):
        from runtime import Runtime
        runtime = object.__new__(Runtime)
        runtime.work = self.directory
        runtime.env = {}
        runtime.handles, runtime.children, runtime.secrets = [], [], set()
        runtime.wait = lambda processes, timeout: None
        runtime.save = lambda name, value: None
        code = [0]
        def spawn(*args, **kwargs):
            kwargs['stdout'].write('diagnostic')
            kwargs['stdout'].flush()
            return SimpleNamespace(returncode=code[0], poll=lambda: code[0])
        with patch('runtime.subprocess.Popen', side_effect=spawn):
            for _ in range(100):
                self.assertEqual(runtime.command(['fake'], 'rpc'), 'diagnostic')
                self.assertTrue(all(stream.closed for stream in runtime.handles))
                self.assertLessEqual(len(runtime.children), 1)
            code[0] = 1
            with self.assertRaisesRegex(RuntimeError, 'failed'):
                runtime.command(['fake'], 'rpc')
            self.assertTrue(all(stream.closed for stream in runtime.handles))
        with patch('runtime.subprocess.Popen', side_effect=OSError('spawn failed')):
            with self.assertRaises(OSError):
                runtime.spawn(['fake'], 'rpc')
        self.assertEqual(runtime.handles, [])
