"""Artifact-free tests for this benchmark harness; no server or database needed."""

import json
import io
from pathlib import Path
import re
import shutil
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from fixtures import Fixture, definitions
from measurement import measure, public_raw, summarize, validate_response
from report import capacity, render
from run import jobs, parser, validate
from runtime import GIB, Runtime, cpu_allocation, json_write
from suites import SIZES, SUITES, allocate_rates, cases, id_template
from progress import status_text, write_status
from run import main


def raw_sample():
    return {"count": 1000, "total": 10000000000, "statusCodeDistribution": {"OK": 1000},
            "latencyDistribution": [{"percentage": p, "latency": ms * 1000000}
                                    for p, ms in ((50, 10), (95, 20), (99, 30))]}


class TemporaryTest(unittest.TestCase):
    def setUp(self):
        self.directory = Path(tempfile.mkdtemp(prefix="kompress-benchmark-unit-", dir="/tmp")).resolve()

    def tearDown(self):
        self.assertEqual(self.directory.parent, Path("/tmp"))
        self.assertTrue(self.directory.name.startswith("kompress-benchmark-unit-"))
        shutil.rmtree(self.directory)


class WorkloadTests(unittest.TestCase):
    def test_journal_setup_requires_catalog_and_active_account_rows(self):
        self.assertEqual(definitions()["chart"][0], [{"name": "account", "fieldType": "ACCOUNT"}])
        calls = []

        def rpc(method, data, token):
            calls.append((method, data, token))
            if method.endswith("/PostTableData"):
                return {"success": True, "insertedId": str(len(calls))}
            self.assertEqual([call[1]["data"]["account"] for call in calls[:-1]], ["311", "601"])
            return {"id": "7"}

        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=lambda message, **kwargs: None), SIZES["small"])
        fixture.tokens["data"] = "data-token"
        fixture.prepare_journal()
        self.assertEqual(fixture.journal_id, 7)
        self.assertEqual(fixture.expected["chart"], 2)
        self.assertTrue(all(call[2] == "data-token" for call in calls))

    def test_setup_grants_import_to_data_role_before_loading(self):
        calls = []

        def rpc(method, data, token):
            calls.append((method, data, token))
            if method.endswith("/Login"):
                return {"accessToken": "data-token" if data["identifier"] == "bench_user" else "admin-token"}
            if method.endswith("/GetTableCatalog"):
                return {"tables": [{"name": name, "id": str(i)} for i, name in enumerate(definitions(), 1)]}
            return {}

        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=lambda message, **kwargs: None), SIZES["small"])
        def load():
            self.assertEqual(fixture.tokens["data"], "data-token")
            self.assertIn(("kompress.auth.AuthService/GrantPermission",
                           {"role": "accountant", "object": "data:bench/*", "action": "import"}, "admin-token"), calls)
        with patch.object(fixture, "load", side_effect=load), patch.object(fixture, "prepare_journal"), patch.object(fixture, "verify"):
            fixture.prepare()

    def test_mix_preserves_total_and_all_operations(self):
        self.assertEqual(allocate_rates(100), {"customer-read": 40, "sql-indexed": 30,
                                             "line-insert": 20, "customer-insert": 10})
        for invalid in (-10, 0, 1, 55):
            with self.assertRaises(ValueError):
                allocate_rates(invalid)

    def test_cases_use_existing_rpc_methods(self):
        proto = Path(__file__).resolve().parents[3] / "common/proto"
        services = {}
        for path in proto.glob("*.proto"):
            source = path.read_text()
            package = re.search(r"package\s+([\w.]+);", source)
            if package:
                for service, body in re.findall(r"service\s+(\w+)\s*\{(.*?)\n\}", source, re.S):
                    services[f"{package[1]}.{service}"] = set(re.findall(r"rpc\s+(\w+)\s*\(", body))
        catalog = cases(SIZES["small"], 42, {}, 1)
        self.assertIn("order-line-hot", SUITES["heavy"].cases)
        self.assertIn("order-line-distributed", SUITES["heavy"].cases)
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

    def test_id_template_is_one_action_detectable_by_ghz(self):
        for size in SIZES.values():
            for rows in size.values():
                template = id_template(rows, 42)
                self.assertEqual(template.count("{{"), 1)
                self.assertEqual(template.count("}}"), 1)
                self.assertTrue(template.startswith("{{add "))
                self.assertIn(f"ternary {max(1, rows // 100)} {rows}", template)
                self.assertNotIn("{{if", template)


class ResultTests(unittest.TestCase):
    def test_smoke_checks_correctness_without_performance_gates(self):
        raw = raw_sample()
        result = summarize(raw, 200, 10, 0, 1, 1, performance_gates=False)
        self.assertTrue(result["passed"])
        self.assertFalse(result["rate_met"])
        raw["statusCodeDistribution"]["OK"] -= 1
        self.assertFalse(summarize(raw, 200, 10, 0, 1, 1, performance_gates=False)["passed"])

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
        metadata = {"config": {"repetitions": 3, "duration": 300, "warmup": 60, "p95_ms": 250, "p99_ms": 1000}}
        trials = [{"suite": "mixed", "size": "small", "rate": 100, "repetition": i, "error": None,
                   "passed": True, "rows": [
                       {**summarize({**raw_sample(), "count": rate * 300, "total": 300000000000,
                                     "statusCodeDistribution": {"OK": rate * 300}}, rate, 300, 0, 250, 1000),
                        "case": name, "phase": "window-1", "launch_offset_s": 1}
                       for name, rate in allocate_rates(100).items()]} for i in range(1, 4)]
        result = capacity(trials, metadata)
        self.assertEqual(len(result), 1)
        self.assertAlmostEqual(result[0]["minimum_successful_rps"], 30000 / 301)
        self.assertEqual(result[0]["worst_operation_p99_ms"], 30)
        self.assertEqual(capacity(trials[:2], metadata), [])
        trials[-1]["passed"] = False
        self.assertEqual(capacity(trials, metadata), [])
        trials[-1]["passed"] = True
        for key, value in (("performance_gates", False), ("errors", 1), ("p99_ms", 1001),
                           ("elapsed_s", 10), ("case", "customer-insert")):
            row = trials[-1]["rows"][0]
            original = row[key]
            row[key] = value
            self.assertEqual(capacity(trials, metadata), [], key)
            row[key] = original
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
    def test_status_preserves_trial_while_updating_resources(self):
        write_status(self.directory, state="running", trial=2, trials=10, phase="Loading customers")
        status = write_status(self.directory, resources={"memory_gib": 2, "available_gib": 20,
                                                       "cpu_cores": 1.5, "disk_gib": 0.2})
        self.assertIn("trial 2/10", status_text(status))
        self.assertIn("Loading customers", status_text(status))
        self.assertIn("RAM 2.0 GiB", status_text(status))
        self.assertFalse((self.directory / "status.json.tmp").exists())
        status["updated_at"] = 0
        self.assertIn("STALE", status_text(status))
        status["state"] = "failed"
        self.assertIn("FAILED", status_text(status))

    def test_full_starts_all_suites_with_bounded_preset(self):
        with patch("sys.argv", ["run.py", "--full", "--features", "full"]), patch("run.launch", return_value=0) as launch:
            self.assertEqual(main(), 0)
        args = launch.call_args.args[0]
        self.assertEqual(args.suite, list(SUITES))
        self.assertEqual(args.repetitions, 1)
        self.assertEqual(args.concurrency, [8])
        self.assertEqual(args.soak_windows, 10)
        self.assertEqual([job["rate"] for job in jobs(args) if job["suite"] == "soak"], [50])

    def test_fixture_loading_is_batched_with_visible_progress(self):
        calls, stages, saved = [], [], {}
        sizes = {"customers": 101, "products": 1, "orders": 1, "lines": 1}
        pending = []

        def rpc(method, data, token):
            calls.append((method.rsplit("/", 1)[1], data))
            if method.endswith("/GetTableImportDescriptor"):
                self.assertEqual(token, "data-token")
                return {"importRevision": "7"}
            if "TableDataImport" in method:
                self.assertEqual(token, "data-token")
            if method.endswith("/BeginTableDataImport"):
                return {"importId": "session"}
            if method.endswith("/StageTableDataImport"):
                self.assertEqual(data["expectedImportRevision"], "7")
                pending[:] = data["rows"]
                return {"stagedRows": str(len(pending)), "totalStagedRows": str(len(pending))}
            if method.endswith("/CommitTableDataImport"):
                return {"success": True, "insertedRows": str(len(pending))}
            if method.endswith("/GetLastTableData"):
                return {"lastId": str(sizes[data["tableName"]])}
            self.fail(method)

        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=stages.append,
                                          save=lambda name, value: saved.update({name: value})), sizes)
        fixture.tokens.update({"admin": "admin-token", "data": "data-token"})
        fixture.load()
        chunks = [data for method, data in calls if method == "StageTableDataImport"]
        self.assertEqual([len(chunk["rows"]) for chunk in chunks], [100, 1, 1, 1, 1])
        self.assertEqual(chunks[1]["rows"][0]["data"]["name"], "Customer 101")
        self.assertNotIn("stock", chunks[2]["rows"][0]["data"])
        self.assertEqual(chunks[-1]["rows"][0]["data"]["product"], "1")
        self.assertEqual(chunks[-1]["rows"][0]["data"]["order"], "1")
        self.assertTrue(any("101" in stage for stage in stages))
        self.assertEqual(len(saved["fixture.json"]["ingestion"]), 4)

    def test_fixture_import_failure_aborts_without_retry(self):
        calls = []

        def rpc(method, data, token):
            calls.append(method.rsplit("/", 1)[1])
            self.assertEqual(token, "data-token")
            if calls[-1] == "GetTableImportDescriptor":
                return {"importRevision": "7"}
            if calls[-1] == "BeginTableDataImport":
                return {"importId": "session"}
            if calls[-1] == "StageTableDataImport":
                return {"stagedRows": 0}
            return {"success": True}

        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=lambda message, **kwargs: None), SIZES["small"])
        fixture.tokens.update({"admin": "admin-token", "data": "data-token"})
        with self.assertRaisesRegex(RuntimeError, "Incomplete staging"):
            fixture.load()
        self.assertEqual(calls, ["GetTableImportDescriptor", "BeginTableDataImport", "StageTableDataImport", "AbortTableDataImport"])

    def test_verification_pages_use_public_aliases_and_reject_missing_rows(self):
        requests = []

        def rpc(method, data, token):
            requests.append(data)
            if len(requests) == 1:
                return {"hits": [{"id": "1", "contentJson": '{"stock": 2}'}]}
            return {}

        fixture = Fixture(SimpleNamespace(rpc=rpc), {"products": 1})
        self.assertEqual(list(fixture.rows("products")), [{"stock": 2}])
        self.assertEqual(requests[1]["columnFilters"][0]["value"], "1")
        fixture.expected["products"] = 2
        with self.assertRaisesRegex(RuntimeError, "Incomplete verification"):
            list(fixture.rows("products"))

    def test_grpc_integrity_rejects_wrong_stock_totals_and_journal_counts(self):
        values = {"products": [{"stock": "2"}], "lines": [{"quantity": 2, "unit_price": "19.99", "line_total": "39.98"}],
                  "calculated_lines": [], "order_lines": []}
        journal = {"journalId": "7", "activeLineCount": "2", "balance": "0.00"}
        saved = {}

        def rpc(method, data, token):
            if method.endswith("/GetTableDataCount"):
                return {"count": str(fixture.expected[data["tableName"]])}
            if method.endswith(("/SearchJournals", "/GetAccountingStatus")):
                self.assertEqual(token, "data-token")
            if method.endswith("/SearchJournals"):
                return {"journals": [journal]}
            if method.endswith("/GetAccountingStatus"):
                return {"allJournalsBalanced": True}
            self.fail(method)

        fixture = Fixture(SimpleNamespace(rpc=rpc, stage=lambda message, **kwargs: None,
                                          save=lambda name, value: saved.update({name: value})),
                          {"customers": 1, "products": 1, "orders": 1, "lines": 1})
        fixture.tokens.update({"admin": "admin-token", "data": "data-token"})
        fixture.journal_id = 7
        fixture.expected["deliveries"] = 1
        fixture.rows = lambda table: iter(values[table])
        fixture.verify()
        self.assertTrue(saved["verification.json"]["passed"])
        values["products"][0]["stock"] = "0"
        with self.assertRaisesRegex(RuntimeError, "stock does not reconcile"):
            fixture.verify()
        values["products"][0]["stock"] = "2"
        values["lines"][0]["line_total"] = "0"
        with self.assertRaisesRegex(RuntimeError, "Invalid calculated totals"):
            fixture.verify()
        values["lines"][0]["line_total"] = "39.98"
        journal["activeLineCount"] = "4"
        with self.assertRaisesRegex(RuntimeError, "Journal line count or balance"):
            fixture.verify()

    def test_parallel_measurement_reconciles_each_writer_and_removes_tokens(self):
        catalog = cases(SIZES["small"], 42, {}, 1)
        selected = [catalog["customer-insert"], catalog["line-insert"]]
        output = self.directory / "output"
        output.mkdir()
        commands, accounted = [], []

        def spawn(command, name):
            commands.append(command)
            json_write(Path(command[command.index("--output") + 1]), raw_sample())
            return SimpleNamespace(returncode=0), io.StringIO("")

        runtime = SimpleNamespace(work=self.directory, output=output, spawn=spawn, target="127.0.0.1:50052", stage=lambda message, **kwargs: None,
                                  wait=lambda processes, timeout: None,
                                  save=lambda name, value: json_write(output / name, value))
        fixture = SimpleNamespace(runtime=runtime, tokens={"data": "secret"},
                                  account=lambda case, count: accounted.append((case.name, count)),
                                  verify=lambda: None)
        args = parser().parse_args([])
        with patch("measurement.api_snapshot", return_value={}):
            rows = measure(fixture, selected, args, "window-1", 10,
                           {case.name: 100 for case in selected}, 8)
        self.assertEqual(accounted, [("customer-insert", 1000), ("line-insert", 1000)])
        self.assertEqual(len(rows), 2)
        self.assertTrue(all("--async" in command for command in commands))
        self.assertEqual(list(self.directory.glob("*-metadata.json")), [])

    def test_stress_and_baseline_fail_when_latency_exceeds_threshold(self):
        case = cases(SIZES["small"], 42, {}, 1)["customer-read"]
        output = self.directory / "output"
        output.mkdir()

        def spawn(command, name):
            json_write(Path(command[command.index("--output") + 1]), raw_sample())
            return SimpleNamespace(returncode=0), io.StringIO("")

        runtime = SimpleNamespace(work=self.directory, output=output, target="localhost:50052",
                                  stage=lambda message, **kwargs: None, spawn=spawn, wait=lambda processes, timeout: None,
                                  save=lambda name, value: None)
        fixture = SimpleNamespace(runtime=runtime, tokens={"data": "secret"},
                                  account=lambda case, count: None, verify=lambda: None)
        args = parser().parse_args(["--p95-ms", "1"])
        with patch("measurement.api_snapshot", return_value={}):
            for phase in ("baseline", "stress"):
                row = measure(fixture, [case], args, phase, 10)[0]
                self.assertTrue(row["valid"])
                self.assertTrue(row["performance_gates"])
                self.assertFalse(row["passed"])

    def test_missing_result_preserves_redacted_ghz_error(self):
        case = cases(SIZES["small"], 42, {}, 1)["customer-read"]
        output = self.directory / "output"
        output.mkdir()
        runtime = SimpleNamespace(work=self.directory, output=output, target="127.0.0.1:50052", stage=lambda message, **kwargs: None,
                                  spawn=lambda command, name: (SimpleNamespace(returncode=1),
                                      io.StringIO("invalid request; authorization: Bearer secret")),
                                  wait=lambda processes, timeout: None)
        fixture = SimpleNamespace(runtime=runtime, tokens={"data": "secret"})
        with patch("measurement.api_snapshot", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "ghz exited 1.*invalid request") as caught:
                measure(fixture, [case], parser().parse_args([]), "smoke", 1)
        self.assertNotIn("secret", str(caught.exception))
        log = (output / "smoke-customer-read-ghz.log").read_text()
        self.assertIn("invalid request", log)
        self.assertNotIn("secret", log)

    def test_report_uses_saved_metadata_and_escapes_html(self):
        metadata = {"started_at": "saved-time", "config": {"repetitions": 3, "duration": 300, "warmup": 60},
                    "limitations": ["<script>bad</script>"]}
        json_write(self.directory / "metadata.json", metadata)
        json_write(self.directory / "results.json", [])
        with patch("subprocess.run", side_effect=AssertionError("Report must not inspect current host")):
            render(self.directory)
        html = (self.directory / "report.html").read_text()
        self.assertTrue((self.directory / "report.typ").exists())
        self.assertIn("saved-time", html)
        self.assertIn("Incomplete run", html)
        self.assertIn("not confirmed sustained capacity", html)
        self.assertIn("including generator launch offsets and drain time", html)
        self.assertNotIn("<script>", html)
        self.assertEqual(json.loads((self.directory / "metadata.json").read_text()), metadata)


if __name__ == "__main__":
    unittest.main()
