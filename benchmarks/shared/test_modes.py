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
    def test_presets_run_one_trial_and_heavy_has_no_rate_cap(self):
        root = Path(__file__).resolve().parents[1]
        for mode in ('controlled', 'heavy'):
            captured = []
            execute = runpy.run_path
            with patch('sys.argv', ['run.py', '--features', 'full', '--execute']), \
                 patch('runpy.run_path', side_effect=lambda *args, **kwargs: captured.extend(__import__('sys').argv[1:])):
                execute(str(root / mode / 'run.py'), run_name='__main__')
            args = parser().parse_args(captured)
            plan = jobs(args)
            self.assertEqual(len(plan), 1)
            self.assertEqual(len(plan[0]['cases']), 4)
            self.assertEqual(args.duration, 240)
            self.assertEqual(args.repetitions, 1)
            self.assertEqual(plan[0]['rate'], 200 if mode == 'controlled' else None)
            if mode == 'heavy':
                self.assertEqual(plan[0]['concurrency'] * len(plan[0]['cases']), 128)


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
        self.assertIn('7.50 successful RPC/s', source)
        self.assertIn('10 RPC errors', source)
        self.assertIn('Incomplete run', source)
        self.assertIn('FAIL:', source)
        self.assertIn('#text(' + literal(metadata['limitations'][0]) + ')', source)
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
