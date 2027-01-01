"""Workload definitions. No processes or database access at import time."""

from dataclasses import dataclass
import math


SIZES = {
    "small": {"customers": 1000, "products": 500, "orders": 2000, "lines": 10000},
    "medium": {"customers": 100000, "products": 50000, "orders": 200000, "lines": 1000000},
    "large": {"customers": 250000, "products": 100000, "orders": 500000, "lines": 2000000},
}


@dataclass(frozen=True)
class Suite:
    description: str
    cases: tuple[str, ...]
    mode: str = "isolated"
    feature: str = ""


from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from controlled.workloads import definitions as controlled_suites
from heavy.workloads import definitions as heavy_suites

SUITES = {**controlled_suites(Suite), **heavy_suites(Suite)}

MIX = {"customer-read": 0.4, "sql-indexed": 0.3, "line-insert": 0.2, "customer-insert": 0.1}


def allocate_rates(total):
    if total < 10 or total % 10:
        raise ValueError("Mixed rates must be positive multiples of 10 RPC/s")
    return {name: round(total * share) for name, share in MIX.items()}


def id_template(rows, seed, hot=False):
    if hot:
        return "1"
    # Coprime stepping visits the entire fixture; every fifth request uses its
    # first 1%. This is deterministic and deliberately not claimed to be random.
    step = 7919
    while math.gcd(step, rows) != 1:
        step += 2
    common = f"(add (mul .RequestNumber {step}) {seed})"
    # ghz detects top-level actions, but does not descend into if branches.
    # Keep the expression in one action so it cannot be cached as literal data.
    modulus = f"(ternary {max(1, rows // 100)} {rows} (eq (mod .RequestNumber 5) 0))"
    return f"{{{{add 1 (mod {common} {modulus})}}}}"


@dataclass
class Case:
    name: str
    rpc: str
    data: dict
    sample: dict
    role: str = "data"
    table: str = ""
    response: str = "object"


def cases(size, seed, table_ids, journal_id):
    profile = {"profileName": "bench"}
    result = {}

    def add(name, service, method, data, sample=None, **options):
        result[name] = Case(name, f"kompress.{service}/{method}", data,
                            data if sample is None else sample, **options)

    def row(table, identity):
        return {**profile, "tableName": table, "id": identity}

    for name, table, hot in (("customer-hot", "customers", True),
                             ("customer-read", "customers", False), ("line-read", "lines", False)):
        add(name, "tables_data.TablesData", "GetTableData",
            row(table, id_template(size[table], seed, hot)), row(table, "1"), response="row")
    add("customer-count", "tables_data.TablesData", "GetTableDataCount",
        {**profile, "tableName": "customers"}, response="count")
    for name, table, column, kind, value, value2 in (
        ("sql-indexed", "customers", "name", "FILTER_TYPE_EQUALS", "Customer 1", None),
        ("sql-range", "customers", "number", "FILTER_TYPE_RANGE", "1", "100"),
        ("sql-scan", "lines", "description", "FILTER_TYPE_EQUALS", "absent-benchmark-value", None),
    ):
        query = {**profile, "tableName": table, "limit": 20,
                 "columnFilters": [{"columnName": column, "filterType": kind, "value": value}]}
        if value2:
            query["columnFilters"][0]["value2"] = value2
        sample = {**query, "columnFilters": [dict(query["columnFilters"][0])]}
        if name == "sql-indexed":
            query["columnFilters"][0]["value"] = "Customer " + id_template(size["customers"], seed)
        add(name, "structured_search.StructuredSearch", "SearchTable", query, sample,
            response="empty-search" if name == "sql-scan" else "search")
    customer = {"name": "Load {{.UUID}}", "number": 1, "active": True}
    line = {"quantity": 2, "unit_price": "19.99", "line_total": "39.98",
            "description": "Load line", "order": id_template(size["orders"], seed),
            "product": id_template(size["products"], seed)}
    for name, table, data in (("customer-insert", "customers", customer),
                               ("line-insert", "lines", line),
                               ("calculated-insert", "calculated_lines", line)):
        sample = {**data}
        sample.update({key: "1" for key in ("order", "product") if key in sample})
        sample["name"] = "Preflight customer" if table == "customers" else sample.get("name")
        if sample.get("name") is None:
            sample.pop("name", None)
        add(name, "tables_data.TablesData", "PostTableData",
            {**profile, "tableName": table, "data": data},
            {**profile, "tableName": table, "data": sample}, table=table, response="insert")
    for name, hot in (("order-line-hot", True), ("order-line-distributed", False)):
        data = {**line, "processed": 2, "order": "1", "product": id_template(size["products"], seed, hot)}
        add(name, "tables_data.TablesData", "PostTableData",
            {**profile, "tableName": "order_lines", "data": data},
            {**profile, "tableName": "order_lines", "data": {**data, "product": "1"}},
            table="order_lines", response="insert")
    for name, hot in (("ledger-hot", True), ("ledger-distributed", False)):
        data = {"quantity": 2, "processed": 2,
                "product": id_template(size["products"], seed, hot)}
        add(name, "tables_data.TablesData", "PostTableData",
            {**profile, "tableName": "deliveries", "data": data},
            {**profile, "tableName": "deliveries", "data": {**data, "product": "1"}},
            table="deliveries", response="insert")
    for name, service, method, data in (
        ("profile-tree", "table_definition.TableDefinition", "GetProfileTree", {}),
        ("table-structure", "table_structure.TableStructureService", "GetTableStructure",
         {**profile, "tableNames": ["customers", "products", "orders", "lines"]}),
        ("validation", "table_validation.TableValidationService", "GetTableValidation",
         {**profile, "tableName": "customers"}),
        ("scripts", "table_script.TableScript", "GetTableScripts",
         {**profile, "tableName": "calculated_lines"}),
        ("authorization", "auth.AuthService", "GetAuthorization", {}),
        ("accounting-status", "accounting.Accounting", "GetAccountingStatus", profile),
    ):
        add(name, service, method, data, role="data" if name in ("authorization", "accounting-status") else "admin")
    for name, service, method, data in (
        ("column-types", "table_definition.TableDefinition", "ListColumnTypes", {}),
        ("profile-details", "table_definition.TableDefinition", "GetProfileDetails", profile),
        ("rename-history", "table_definition.TableDefinition", "GetAliasChangeHistory", {**profile, "limit": 20}),
        ("hydrate-script", "table_script.TableScript", "HydrateScriptDependencies", {
            **profile, "tableName": "order_lines", "rowData": {
                "quantity": "2", "unit_price": "19.99", "line_total": "39.98", "processed": "2",
                "order": "1", "product": "1"}}),
        ("accounting-queue", "accounting.Accounting", "ListUnbalancedJournals", {**profile, "pageSize": 20}),
    ):
        add(name, service, method, data, role="data" if name == "accounting-queue" else "admin")
    add("table-first-row", "tables_data.TablesData", "GetTableDataByPosition",
        {**profile, "tableName": "customers", "position": 1, "navigationMode": "ROW_NAVIGATION_MODE_POSITION"})
    add("journal-append", "accounting.Accounting", "PostJournal",
        {**profile, "journalId": str(journal_id), "lines": journal_lines()}, table="journal_lines")
    for name, method in (("fulltext-search", "Search"), ("fulltext-count", "Count")):
        add(name, "search.Searcher", method,
            {**profile, "tableName": "customers", "freeQuery": "Customer", "limit": 20},
            response="search" if method == "Search" else "count")
    add("analytics-catalog", "analytics.AnalyticsService", "GetAnalyticsCatalog", profile)
    for name, sql in (
        ("analytics-select", "SELECT id, name FROM customers ORDER BY id LIMIT 100"),
        ("analytics-group", "SELECT quantity, COUNT(*) AS rows FROM lines GROUP BY quantity"),
    ):
        add(name, "analytics.AnalyticsService", "ExecuteAnalyticsQuery",
            {**profile, "sql": sql, "maxRows": 100}, response="stream")
    return result


def journal_lines():
    return [{"side": side, "account": account, "amount": "10.00", "description": "Benchmark"}
            for side, account in (("JOURNAL_SIDE_DEBIT", "311"), ("JOURNAL_SIDE_CREDIT", "601"))]
