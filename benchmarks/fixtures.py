"""Current public-API setup and explicit SQL-only bulk fixture loading."""

from decimal import Decimal
import json
import re
import secrets

from suites import journal_lines


def identifier(value):
    if not re.fullmatch(r"[a-zA-Z0-9_]+", value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return '"' + value + '"'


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
        "deliveries": ([column("product", "LINK(products)", required=True),
                        column("quantity", "INT"), column("processed", "INT")], [], []),
    }


class Fixture:
    def __init__(self, runtime, size):
        self.runtime = runtime
        self.size = size
        self.tokens = {}
        self.columns = {}
        self.table_ids = {}
        self.expected = {**size, "chart": 2, "calculated_lines": 0, "deliveries": 0, "journal_lines": 2}

    def rpc(self, service, method, data, role="admin"):
        return self.runtime.rpc(f"komp_ac.{service}/{method}", data, self.tokens.get(role))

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
        self.tokens["data"] = self.rpc(auth, "Login", {"identifier": "bench_user", "password": password})["accessToken"]
        records = json.loads(self.runtime.sql("""
            SELECT json_agg(row_to_json(c)) FROM (
              SELECT d.table_name, d.id, c.display_name, c.physical_name
              FROM table_definition_columns c
              JOIN table_definitions d ON d.id = c.table_definition_id
              JOIN schemas s ON s.id = d.schema_id WHERE s.name = 'bench'
            ) c"""))
        for record in records:
            self.table_ids[record["table_name"]] = int(record["id"])
            self.columns.setdefault(record["table_name"], {})[record["display_name"]] = record["physical_name"]
        for table, target, script in (
            ("calculated_lines", "line_total", '(money-mul (steel_get_column "calculated_lines" "unit_price") (steel_get_column "calculated_lines" "quantity"))'),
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

    def col(self, table, alias):
        return identifier(self.columns[table][alias])

    def load(self):
        sizes = self.size
        values = {
            "customers": {"name": "'Customer ' || n", "number": "n", "active": "TRUE"},
            "products": {"name": "'Product ' || n", "unit_price": "19.99", "stock": "0"},
            "orders": {"name": "'Order ' || n", "customer": f"1 + ((n - 1) % {sizes['customers']})"},
            "lines": {"quantity": "2", "unit_price": "19.99", "line_total": "39.98",
                      "description": "'Line class ' || (n % 1000)",
                      "order": f"1 + ((n - 1) % {sizes['orders']})",
                      "product": f"1 + ((n - 1) % {sizes['products']})"},
        }
        for table, expressions in values.items():
            cols = [self.col(table, alias) for alias in expressions]
            sql_values = list(expressions.values())
            for alias in ({"orders": ("customer",), "lines": ("order", "product",)}.get(table, ())):
                cols.append(identifier(self.columns[table][alias] + "_version"))
                sql_values.append("1")
            for first in range(1, sizes[table] + 1, 10000):
                last = min(first + 9999, sizes[table])
                self.runtime.stage(f"Loading {table}: rows {first:,}–{last:,} of {sizes[table]:,}")
                self.runtime.sql(f"INSERT INTO bench.{identifier(table)} ({', '.join(cols)}) "
                                 f"SELECT {', '.join(sql_values)} FROM generate_series({first}, {last}) n")
            self.runtime.stage(f"Analyzing {table}")
            self.runtime.sql(f"ANALYZE bench.{identifier(table)}")
        self.runtime.save("fixture.json", {"rows": sizes, "physical_columns": self.columns,
                                          "load_method": "SQL generate_series; not server ingestion"})

    def account(self, case, count):
        if case.table:
            self.expected[case.table] += count * (2 if case.table == "journal_lines" else 1)

    def verify(self):
        self.runtime.stage("Verifying row counts, calculated totals, stock and journal balance")
        actual = {}
        for table, expected in self.expected.items():
            count = int(self.runtime.sql(f"SELECT COUNT(*) FROM bench.{identifier(table)}"))
            actual[table] = count
            if count != expected:
                raise RuntimeError(f"Integrity failure for {table}: expected {expected}, found {count}")
        stock = Decimal(self.runtime.sql(f"SELECT COALESCE(SUM({self.col('products', 'stock')}), 0) FROM bench.products"))
        if stock != self.expected["deliveries"] * 2:
            raise RuntimeError("Quantity-ledger stock does not reconcile with successful deliveries")
        for table in ("lines", "calculated_lines"):
            invalid = int(self.runtime.sql(
                f"SELECT COUNT(*) FROM bench.{identifier(table)} WHERE "
                f"{self.col(table, 'line_total')} IS DISTINCT FROM "
                f"{self.col(table, 'quantity')} * {self.col(table, 'unit_price')}"))
            if invalid:
                raise RuntimeError(f"Invalid calculated totals in {table}")
        balance = self.runtime.sql("SELECT COALESCE(SUM(balance), 0) FROM bench.general_ledger")
        if Decimal(balance) != 0:
            raise RuntimeError("Balanced journal appends produced a nonzero balance")
        self.runtime.save("verification.json", {"passed": True, "expected": self.expected,
                                               "actual": actual, "stock": str(stock), "balance": balance})

    def enable_fulltext(self):
        health = self.rpc("search.SearchHealth", "GetHealth", {}, "data")
        if not health.get("enabled"):
            raise RuntimeError("fulltext suite requires a binary built with tantivy")
        self.rpc("search.SearchAdmin", "ReindexTable", {"profileName": "bench", "tableName": "customers"})
        self.runtime.until(lambda: self.rpc("search.SearchHealth", "GetHealth", {}, "data").get("healthy"), 120)
