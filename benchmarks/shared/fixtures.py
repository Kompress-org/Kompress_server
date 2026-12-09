"""Fixture creation and integrity verification through public gRPC APIs."""

from decimal import Decimal
import json
import time
import secrets

from suites import journal_lines


def column(name, kind, **options):
    return {"name": name, "fieldType": kind, **options}


def definitions():
    money = lambda name: column(name, "MONEY", currency="EUR")
    line = [column("quantity", "INT"), money("unit_price"), money("line_total"),
            column("description", "TEXT"), column("order", "LINK(orders)", required=True),
            column("product", "LINK(products)", required=True)]
    return {
        "chart": ([column("account", "ACCOUNT")], [], ["account"]),
        "customers": ([column("name", "TEXT", required=True), column("number", "INT"),
                       column("active", "BOOLEAN")], ["name", "number"], ["name"]),
        "products": ([column("name", "TEXT"), money("unit_price"),
                      column("stock", "INT", quantityLedger=True)], ["name"], ["name"]),
        "orders": ([column("name", "TEXT"), column("customer", "LINK(customers)", required=True)],
                   ["name"], ["name"]),
        "lines": (line, [], []),
        "calculated_lines": (line, [], []),
        "order_lines": ([*line, column("processed", "INT")], [], []),
        "deliveries": ([column("product", "LINK(products)", required=True),
                        column("quantity", "INT"), column("processed", "INT")], [], []),
    }


class Fixture:
    def __init__(self, runtime, size):
        self.runtime = runtime
        self.size = size
        self.tokens = {}
        self.table_ids = {}
        self.expected = {**size, "chart": 2, "calculated_lines": 0, "order_lines": 0, "deliveries": 0, "journal_lines": 2}

    def rpc(self, service, method, data, role="admin"):
        return self.runtime.rpc(f"kompress.{service}/{method}", data, self.tokens.get(role))

    def prepare(self):
        self.runtime.stage("Creating users, grants, table definitions and scripts")
        auth = "auth.AuthService"
        self.tokens["admin"] = self.rpc(auth, "Login", {"identifier": "admin", "password": ""})["accessToken"]
        password = secrets.token_urlsafe(24)
        self.rpc(auth, "ChangePassword", {"currentPassword": "", "newPassword": password,
                                         "newPasswordConfirmation": password})
        self.tokens["admin"] = self.rpc(auth, "Login", {"identifier": "admin", "password": password})["accessToken"]
        self.rpc(auth, "Register", {"username": "bench_user", "email": "bench@example.invalid",
                                   "password": password, "passwordConfirmation": password,
                                   "timezone": "UTC", "phoneCountry": "SK"})
        self.rpc(auth, "AssignUserRole", {"username": "bench_user", "role": "accountant"})
        for table, (columns, indexes, display) in definitions().items():
            self.rpc("table_definition.TableDefinition", "PostTableDefinition", {
                "profileName": "bench", "tableName": table, "columns": columns,
                "indexes": indexes, "rowDisplayColumns": display, "accountingCurrency": "EUR",
                "rateSourceId": "ecb"})
        for obj in ("data:bench/*", "journal:bench"):
            for action in ("read", "insert"):
                self.rpc(auth, "GrantPermission", {"role": "accountant", "object": obj, "action": action})
        self.rpc(auth, "GrantPermission", {"role": "accountant", "object": "data:bench/*", "action": "import"})
        self.tokens["data"] = self.rpc(auth, "Login", {"identifier": "bench_user", "password": password})["accessToken"]
        catalog = self.rpc("table_definition.TableDefinition", "GetTableCatalog", {"profileName": "bench"})
        self.table_ids = {table["name"]: int(table["id"]) for table in catalog["tables"]}
        for table, target, script in (
            ("calculated_lines", "line_total", '(money-mul (steel_get_column "calculated_lines" "unit_price") (steel_get_column "calculated_lines" "quantity"))'),
            ("order_lines", "line_total", '(money-mul (steel_get_column "order_lines" "unit_price") (steel_get_column "order_lines" "quantity"))'),
            ("order_lines", "processed", '(quantity-add "product" "stock" (steel_get_column "order_lines" "quantity"))'),
            ("deliveries", "processed", '(quantity-add "product" "stock" (steel_get_column "deliveries" "quantity"))'),
        ):
            self.rpc("table_script.TableScript", "PostTableScript", {
                "tableDefinitionId": str(self.table_ids[table]), "targetColumn": target,
                "script": script, "description": "Benchmark fixture"})
        self.load()
        self.prepare_journal()
        self.verify()

    def prepare_journal(self):
        self.runtime.stage("Creating account rows and seed journal")
        for account in dict.fromkeys(line["account"] for line in journal_lines()):
            response = self.rpc("tables_data.TablesData", "PostTableData", {
                "profileName": "bench", "tableName": "chart", "data": {"account": account}}, "data")
            if not response.get("success") or int(response.get("insertedId", 0)) <= 0:
                raise RuntimeError(f"Failed to create benchmark account {account}")
        journal = self.rpc("accounting.Accounting", "PostJournal", {
            "profileName": "bench", "currency": "EUR", "journalName": "BENCH",
            "description": "Benchmark", "lines": journal_lines()}, "data")
        self.journal_id = int(journal["id"])

    def load(self):
        sizes = self.size
        builders = {
            "customers": lambda n: {"name": f"Customer {n}", "number": n, "active": True},
            "products": lambda n: {"name": f"Product {n}", "unit_price": "19.99"},
            "orders": lambda n: {"name": f"Order {n}", "customer": str(1 + (n - 1) % sizes["customers"])},
            "lines": lambda n: {"quantity": 2, "unit_price": "19.99", "line_total": "39.98",
                                 "description": f"Line class {n % 1000}",
                                 "order": str(1 + (n - 1) % sizes["orders"]),
                                 "product": str(1 + (n - 1) % sizes["products"])},
        }
        measurements = []
        for table, build in builders.items():
            descriptor = self.rpc("table_structure.TableStructureService", "GetTableImportDescriptor",
                                  {"profileName": "bench", "tableName": table}, "data")
            revision = int(descriptor["tableRevision"])
            if revision <= 0:
                raise RuntimeError(f"Invalid import-contract revision for {table}")
            started = time.monotonic()
            for first in range(1, sizes[table] + 1, 100):
                last = min(first + 99, sizes[table])
                self.runtime.stage(f"Loading {table} through gRPC: rows {first:,}–{last:,} of {sizes[table]:,}")
                session = self.rpc("tables_data.TablesData", "BeginTableDataImport", {"profileName": "bench"}, "data")
                request = {"importId": session["importId"]}
                try:
                    staged = self.rpc("tables_data.TablesData", "StageTableDataImport", {
                        **request, "tableName": table, "expectedTableRevision": str(revision),
                        "rows": [{"data": build(n)} for n in range(first, last + 1)]}, "data")
                    count = last - first + 1
                    if int(staged.get("stagedRows", 0)) != count or int(staged.get("totalStagedRows", 0)) != count:
                        raise RuntimeError(f"Incomplete staging for {table}")
                    committed = self.rpc("tables_data.TablesData", "CommitTableDataImport", request, "data")
                    if not committed.get("success") or int(committed.get("insertedRows", 0)) != count:
                        raise RuntimeError(f"Incomplete import for {table}")
                except Exception:
                    self.rpc("tables_data.TablesData", "AbortTableDataImport", request, "data")
                    raise
            elapsed = time.monotonic() - started
            measurements.append({"table": table, "rows": sizes[table], "elapsed_s": elapsed,
                                 "rows_per_s": sizes[table] / elapsed})
            last_row = self.rpc("tables_data.TablesData", "GetLastTableData",
                                {"profileName": "bench", "tableName": table})
            if int(last_row.get("lastId", 0)) != sizes[table]:
                raise RuntimeError(f"Fixture IDs for {table} do not match workload templates")
            self.runtime.save("fixture.json", {"rows": sizes, "load_method": "gRPC staged imports; 100 rows per commit",
                                              "ingestion": measurements,
                                              "timing": "End-to-end setup including grpcurl process and reflection overhead"})

    def rows(self, table):
        after = 0
        seen = 0
        while True:
            response = self.rpc("search2.Search2", "SearchTable", {
                "profileName": "bench", "tableName": table, "limit": 500, "orderBy": "id",
                "columnFilters": [{"columnName": "id", "filterType": "GREATER_THAN", "value": str(after)}]})
            hits = response.get("hits", [])
            if not hits:
                if seen != self.expected[table]:
                    raise RuntimeError(f"Incomplete verification rows for {table}")
                return
            for hit in hits:
                identity = int(hit["id"])
                if identity <= after:
                    raise RuntimeError(f"Non-advancing verification page for {table}")
                after = identity
                seen += 1
                yield json.loads(hit["contentJson"])

    def account(self, case, count):
        if case.table:
            self.expected[case.table] += count * (2 if case.table == "journal_lines" else 1)

    def verify(self):
        self.runtime.stage("Verifying row counts, calculated totals, stock and journal balance")
        actual = {}
        for table, expected in self.expected.items():
            if table == "journal_lines":
                continue
            response = self.rpc("tables_data.TablesData", "GetTableDataCount",
                                {"profileName": "bench", "tableName": table})
            count = int(response.get("count", 0))
            actual[table] = count
            if count != expected:
                raise RuntimeError(f"Integrity failure for {table}: expected {expected}, found {count}")
        stock = sum((Decimal(str(row["stock"])) for row in self.rows("products")), Decimal(0))
        if stock != (self.expected["deliveries"] + self.expected["order_lines"]) * 2:
            raise RuntimeError("Quantity-ledger stock does not reconcile with successful deliveries")
        for table in ("lines", "calculated_lines", "order_lines"):
            for row in self.rows(table):
                if Decimal(str(row["line_total"])) != Decimal(str(row["quantity"])) * Decimal(str(row["unit_price"])):
                    raise RuntimeError(f"Invalid calculated totals in {table}")
        journals = self.rpc("accounting.Accounting", "SearchJournals", {"profileName": "bench", "pageSize": 2}, "data")
        entries = journals.get("journals", [])
        if len(entries) != 1 or int(entries[0]["journalId"]) != self.journal_id:
            raise RuntimeError("Expected exactly the benchmark journal")
        journal = entries[0]
        actual["journal_lines"] = int(journal.get("activeLineCount", 0))
        balance = Decimal(journal["balance"])
        if actual["journal_lines"] != self.expected["journal_lines"] or balance != 0:
            raise RuntimeError("Journal line count or balance does not reconcile")
        status = self.rpc("accounting.Accounting", "GetAccountingStatus", {"profileName": "bench"}, "data")
        if not status.get("allJournalsBalanced"):
            raise RuntimeError("Accounting status reports unbalanced journals")
        self.runtime.save("verification.json", {"passed": True, "expected": self.expected,
                                               "actual": actual, "stock": str(stock), "balance": str(balance)})

    def enable_fulltext(self):
        health = self.rpc("search.SearchHealth", "GetHealth", {}, "data")
        if not health.get("enabled"):
            raise RuntimeError("fulltext suite requires a binary built with tantivy")
        self.rpc("search.SearchAdmin", "ReindexTable", {"profileName": "bench", "tableName": "customers"})
        self.runtime.until(lambda: self.rpc("search.SearchHealth", "GetHealth", {}, "data").get("healthy"), 120)
