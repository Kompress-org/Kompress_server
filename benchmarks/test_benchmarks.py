"""Artifact-free tests for this benchmark harness; no server or database needed."""

import json
from pathlib import Path
import re
import shutil
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from fixtures import definitions, identifier
from measurement import measure, public_raw, summarize, validate_response
from report import capacity, render
from run import jobs, parser, validate
from runtime import GIB, Runtime, cpu_allocation, json_write
from suites import SIZES, SUITES, allocate_rates, cases, id_template


def raw_sample():
    return {"count": 1000, "total": 10000000000, "statusCodeDistribution": {"OK": 1000},
            "latencyDistribution": [{"percentage": p, "latency": ms * 1000000}
                                    for p, ms in ((50, 10), (95, 20), (99, 30))]}


class TemporaryTest(unittest.TestCase):
    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix="komp-benchmark-unit-", dir="/tmp")).resolve()

    def tearDown(self):
        self.assertEqual(self.directory.parent, Path("/tmp"))
        self.assertTrue(self.directory.name.startswith("komp-benchmark-unit-"))
        shutil.rmtree(self.directory)


class WorkloadTests(unittest.TestCase):
    def test_mix_preserves_total_and_all_operations(self):
        self.assertEqual(allocate_rates(100), {"customer-read": 40, "sql-indexed": 30,
                                             "line-insert": 20, "customer-insert": 10})
        for invalid in (-10, 0, 1, 55):
            with self.assertRaises(ValueError):
                allocate_rates(invalid)

    def test_sql_identifiers_cannot_change_query_structure(self):
        self.assertEqual(identifier("column_42"), '"column_42"')
        self.assertEqual(identifier("42"), '"42"')
        self.assertEqual(identifier("42_version"), '"42_version"')
        for invalid in ('x"; DROP TABLE users;', "a.b", "a b", ""):
            with self.assertRaises(ValueError):
                identifier(invalid)

    def test_cases_use_existing_rpc_methods(self):
        proto = Path(__file__).resolve().parents[2] / "common/proto"
        services = {}
        for path in proto.glob("*.proto"):
            source = path.read_text()
            package = re.search(r"package\s+([\w.]+);", source)
            if package:
                for service, body in re.findall(r"service\s+(\w+)\s*\{(.*?)\n\}", source, re.S):
                    services[f"{package[1]}.{service}"] = set(re.findall(r"rpc\s+(\w+)\s*\(", body))
        catalog = cases(SIZES["small"], 42, {}, 1)
        for suite in SUITES.values():
            for name in suite.cases:
                service, method = catalog[name].rpc.split("/")
                self.assertIn(method, services[service], name)

    def test_links_use_current_column_contract_and_declared_aliases(self):
        tables = definitions()
        for table, (columns, indexes, display) in tables.items():
            names = {column["name"] for column in columns}
            self.assertTrue(set(indexes).issubset(names))
            self.assertTrue(set(display).issubset(names))
            for column in columns:
                if column["fieldType"].startswith("LINK("):
                    self.assertIn(column["fieldType"][5:-1], tables)
        catalog = cases(SIZES["small"], 42, {}, 1)
        for case in catalog.values():
            if case.response == "insert":
                names = {column["name"] for column in tables[case.table][0]}
                self.assertTrue(set(case.data["data"]).issubset(names))
                self.assertNotIn("{{", json.dumps(case.sample))

    def test_plan_isolated_trials_and_soak_windows(self):
        args = parser().parse_args(["--suite", "writes", "--concurrency", "1", "8", "--repetitions", "2"])
        self.assertEqual(len(jobs(args)), 12)
        args = parser().parse_args(["--suite", "soak", "--rates", "100", "--repetitions", "1"])
        validate(args)
        self.assertEqual(len(jobs(args)), 1)
        self.assertEqual(len(jobs(args)[0]["cases"]), 4)

    def test_feature_validation_does_not_silently_skip_cases(self):
        args = parser().parse_args(["--suite", "fulltext", "--execute", "--features", "default"])
        with self.assertRaises(ValueError):
            validate(args)
        args.features = "full"
        validate(args)

    def test_id_templates_are_deterministic_and_hot_case_is_explicit(self):
        self.assertEqual(id_template(1000, 42), id_template(1000, 42))
        self.assertNotEqual(id_template(1000, 42), id_template(1000, 43))
        self.assertEqual(id_template(1000, 42, True), "1")


class ResultTests(unittest.TestCase):
    def test_errors_do_not_inflate_successful_throughput(self):
        raw = raw_sample()
        raw["statusCodeDistribution"] = {"OK": 500, "Internal": 500}
        result = summarize(raw, 100, 10, 0, 250, 1000)
        self.assertEqual(result["successful_rps"], 50)
        self.assertFalse(result["passed"])

    def test_low_achieved_rate_and_missing_percentiles_fail(self):
        self.assertFalse(summarize(raw_sample(), 200, 10, 0, 250, 1000)["passed"])
        raw = raw_sample()
        raw["latencyDistribution"].pop()
        self.assertFalse(summarize(raw, 100, 10, 0, 250, 1000)["valid"])
        self.assertFalse(summarize(raw_sample(), 100, 10, 1, 250, 1000)["valid"])

    def test_response_semantics_are_checked(self):
        catalog = cases(SIZES["small"], 42, {}, 1)
        for name, value in (("customer-insert", {"success": False}), ("customer-read", {}),
                            ("sql-indexed", {}), ("analytics-select", [{"rowCount": "100"}])):
            with self.assertRaises(RuntimeError):
                validate_response(catalog[name], value)
        validate_response(catalog["sql-scan"], {})
        validate_response(catalog["customer-insert"], {"success": True, "insertedId": "1"})

    def test_public_raw_removes_authentication_options(self):
        raw = {**raw_sample(), "options": {"metadata": {"authorization": "Bearer secret"}}}
        self.assertNotIn("secret", json.dumps(public_raw(raw)))
        self.assertEqual(public_raw(raw)["count"], 1000)

    def test_capacity_needs_complete_independent_confirmation(self):
        metadata = {"config": {"repetitions": 3, "duration": 300, "warmup": 60}}
        trials = [{"suite": "mixed", "size": "small", "rate": 100, "repetition": i,
                   "passed": True, "rows": [{"successful_rps": 25}] * 4} for i in range(1, 4)]
        self.assertEqual(len(capacity(trials, metadata)), 1)
        self.assertEqual(capacity(trials[:2], metadata), [])
        trials[-1]["passed"] = False
        self.assertEqual(capacity(trials, metadata), [])
        trials[-1]["passed"] = True
        metadata["config"]["duration"] = 60
        self.assertEqual(capacity(trials, metadata), [])


class ResourceTests(unittest.TestCase):
    def test_reserve_both_smt_siblings(self):
        def read(path):
            cpu = int(re.search(r"cpu(\d+)/", str(path))[1])
            return "0" if path.name == "physical_package_id" else str(cpu % 6)
        with patch("os.sched_getaffinity", return_value=set(range(12))), patch.object(Path, "read_text", read):
            allowed, reserved = cpu_allocation()
        self.assertEqual(reserved, [0, 6])
        self.assertEqual(allowed, [1, 2, 3, 4, 5, 7, 8, 9, 10, 11])

    def test_memory_guard_aborts_before_starting_more_work(self):
        runtime = object.__new__(Runtime)
        runtime.next_sample = 0
        with patch("runtime.available_memory", return_value=4 * GIB):
            with self.assertRaisesRegex(RuntimeError, "5 GiB reserve"):
                runtime.guard()


class PipelineTests(TemporaryTest):
    def test_parallel_measurement_reconciles_each_writer_and_removes_tokens(self):
        catalog = cases(SIZES["small"], 42, {}, 1)
        selected = [catalog["customer-insert"], catalog["line-insert"]]
        output = self.directory / "output"
        output.mkdir()
        commands, accounted = [], []

        def spawn(command, name):
            commands.append(command)
            json_write(Path(command[command.index("--output") + 1]), raw_sample())
            return SimpleNamespace(returncode=0), None

        runtime = SimpleNamespace(work=self.directory, output=output, spawn=spawn, target="127.0.0.1:50052",
                                  wait=lambda processes, timeout: None,
                                  save=lambda name, value: json_write(output / name, value))
        fixture = SimpleNamespace(runtime=runtime, tokens={"data": "secret"},
                                  account=lambda case, count: accounted.append((case.name, count)),
                                  verify=lambda: None)
        args = parser().parse_args([])
        with patch("measurement.database_snapshot", return_value={}):
            rows = measure(fixture, selected, args, "window-1", 10,
                           {case.name: 100 for case in selected}, 8)
        self.assertEqual(accounted, [("customer-insert", 1000), ("line-insert", 1000)])
        self.assertEqual(len(rows), 2)
        self.assertTrue(all("--async" in command for command in commands))
        self.assertEqual(list(self.directory.glob("*-metadata.json")), [])

    def test_report_uses_saved_metadata_and_escapes_html(self):
        metadata = {"started_at": "saved-time", "config": {"repetitions": 3, "duration": 300, "warmup": 60},
                    "limitations": ["<script>bad</script>"]}
        json_write(self.directory / "metadata.json", metadata)
        json_write(self.directory / "results.json", [])
        with patch("subprocess.run", side_effect=AssertionError("Report must not inspect current host")):
            render(self.directory)
        html = (self.directory / "report.html").read_text()
        self.assertIn("saved-time", html)
        self.assertIn("Incomplete run", html)
        self.assertNotIn("<script>", html)
        self.assertEqual(json.loads((self.directory / "metadata.json").read_text()), metadata)


if __name__ == "__main__":
    unittest.main()
