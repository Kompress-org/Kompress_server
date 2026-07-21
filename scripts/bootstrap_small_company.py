#!/usr/bin/env python3
"""Create and populate a deterministic five-person-company demo over gRPC.

The script intentionally shells out to grpcurl instead of requiring generated
Python protobuf modules. It never deletes an existing profile and checkpoints
every created row so an interrupted run can be resumed safely.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any


ZERO = Decimal("0")
HUNDRED = Decimal("100")


def money(value: Decimal | str | int) -> str:
    return str(Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def number(value: Decimal | str | int) -> str:
    value = Decimal(value)
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def column(
    name: str,
    field_type: str,
    *,
    rounding: bool = False,
    recompute: bool = False,
) -> dict[str, Any]:
    result: dict[str, Any] = {"name": name, "field_type": field_type}
    if rounding:
        result["rounding"] = "MONEY_ROUNDING_HALF_UP"
    if recompute:
        result["recompute_on_dependency_change"] = True
    return result


def link(name: str, required: bool = True) -> dict[str, Any]:
    return {"linked_table_name": name, "required": required}


TABLES: list[dict[str, Any]] = [
    {
        "table_name": "employee",
        "row_display_column": "name",
        "base_currency": "EUR",
        "columns": [
            column("code", "TEXT"), column("name", "TEXT"), column("role", "TEXT"),
            column("email", "TEXT"), column("hourly_cost", "MONEY", rounding=True),
        ],
    },
    {
        "table_name": "customer",
        "row_display_column": "name",
        "base_currency": "EUR",
        "columns": [
            column("code", "TEXT"), column("name", "TEXT"), column("city", "TEXT"),
            column("ico", "TEXT"), column("email", "TEXT"),
            column("service_rate", "MONEY", rounding=True),
        ],
    },
    {
        "table_name": "supplier",
        "row_display_column": "name",
        "columns": [
            column("code", "TEXT"), column("name", "TEXT"), column("city", "TEXT"),
            column("ico", "TEXT"), column("email", "TEXT"),
        ],
    },
    {
        "table_name": "product",
        "row_display_column": "name",
        "base_currency": "EUR",
        "columns": [
            column("sku", "TEXT"), column("name", "TEXT"), column("kind", "TEXT"),
            column("unit", "TEXT"), column("purchase_price", "MONEY", rounding=True),
            column("sale_price", "MONEY", rounding=True), column("tax_rate", "DECIMAL(5,2)"),
            column("reorder_level", "DECIMAL(12,3)"),
        ],
    },
    {
        "table_name": "lead",
        "row_display_column": "company_name",
        "base_currency": "EUR",
        "links": [link("employee")],
        "columns": [
            column("code", "TEXT"), column("company_name", "TEXT"), column("contact_name", "TEXT"),
            column("status", "TEXT"), column("probability", "DECIMAL(5,2)"),
            column("expected_value", "MONEY", rounding=True),
            column("weighted_value", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "sales_order",
        "row_display_column": "number",
        "base_currency": "EUR",
        "links": [link("customer"), link("employee")],
        "columns": [
            column("number", "TEXT"), column("order_date", "DATE"), column("status", "TEXT"),
            column("subtotal", "MONEY", rounding=True, recompute=True),
            column("tax_total", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
            column("margin", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "sales_order_line",
        "row_display_column": "description",
        "base_currency": "EUR",
        "links": [link("sales_order"), link("product")],
        "columns": [
            column("description", "TEXT"), column("quantity", "DECIMAL(12,3)"),
            column("unit_price", "MONEY", rounding=True), column("discount_rate", "DECIMAL(5,2)"),
            column("tax_rate", "DECIMAL(5,2)"),
            column("gross", "MONEY", rounding=True, recompute=True),
            column("discount_amount", "MONEY", rounding=True, recompute=True),
            column("net", "MONEY", rounding=True, recompute=True),
            column("tax", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
            column("cost_total", "MONEY", rounding=True, recompute=True),
            column("margin", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "sales_invoice",
        "row_display_column": "number",
        "base_currency": "EUR",
        "links": [link("sales_order"), link("customer")],
        "columns": [
            column("number", "TEXT"), column("issue_date", "DATE"), column("due_date", "DATE"),
            column("status", "TEXT"), column("subtotal", "MONEY", rounding=True, recompute=True),
            column("tax_total", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
            column("paid", "MONEY", rounding=True, recompute=True),
            column("due", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "customer_payment",
        "row_display_column": "reference",
        "base_currency": "EUR",
        "links": [link("sales_invoice")],
        "columns": [
            column("reference", "TEXT"), column("payment_date", "DATE"),
            column("method", "TEXT"), column("amount", "MONEY", rounding=True),
        ],
    },
    {
        "table_name": "purchase_order",
        "row_display_column": "number",
        "base_currency": "EUR",
        "links": [link("supplier"), link("employee")],
        "columns": [
            column("number", "TEXT"), column("order_date", "DATE"), column("status", "TEXT"),
            column("subtotal", "MONEY", rounding=True, recompute=True),
            column("tax_total", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "purchase_order_line",
        "row_display_column": "description",
        "base_currency": "EUR",
        "links": [link("purchase_order"), link("product")],
        "columns": [
            column("description", "TEXT"), column("quantity", "DECIMAL(12,3)"),
            column("unit_cost", "MONEY", rounding=True), column("tax_rate", "DECIMAL(5,2)"),
            column("net", "MONEY", rounding=True, recompute=True),
            column("tax", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "supplier_invoice",
        "row_display_column": "number",
        "base_currency": "EUR",
        "links": [link("purchase_order"), link("supplier")],
        "columns": [
            column("number", "TEXT"), column("issue_date", "DATE"), column("due_date", "DATE"),
            column("status", "TEXT"), column("subtotal", "MONEY", rounding=True, recompute=True),
            column("tax_total", "MONEY", rounding=True, recompute=True),
            column("total", "MONEY", rounding=True, recompute=True),
            column("paid", "MONEY", rounding=True, recompute=True),
            column("due", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "supplier_payment",
        "row_display_column": "reference",
        "base_currency": "EUR",
        "links": [link("supplier_invoice")],
        "columns": [
            column("reference", "TEXT"), column("payment_date", "DATE"),
            column("method", "TEXT"), column("amount", "MONEY", rounding=True),
        ],
    },
    {
        "table_name": "stock_movement",
        "row_display_column": "reference",
        "base_currency": "EUR",
        "links": [link("product"), link("employee")],
        "columns": [
            column("reference", "TEXT"), column("movement_date", "DATE"), column("kind", "TEXT"),
            column("direction", "DECIMAL(2,0)"), column("quantity", "DECIMAL(12,3)"),
            column("unit_cost", "MONEY", rounding=True),
            column("signed_quantity", "DECIMAL(12,3)", recompute=True),
            column("value", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "stock_position",
        "row_display_column": "label",
        "base_currency": "EUR",
        "links": [link("product")],
        "columns": [
            column("label", "TEXT"), column("incoming_quantity", "DECIMAL(12,3)"),
            column("outgoing_quantity", "DECIMAL(12,3)"),
            column("on_hand", "DECIMAL(12,3)", recompute=True),
            column("inventory_value", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "expense",
        "row_display_column": "description",
        "base_currency": "EUR",
        "links": [link("employee"), link("supplier", False)],
        "columns": [
            column("expense_date", "DATE"), column("category", "TEXT"), column("description", "TEXT"),
            column("net", "MONEY", rounding=True), column("tax", "MONEY", rounding=True),
            column("total", "MONEY", rounding=True, recompute=True),
        ],
    },
    {
        "table_name": "time_entry",
        "row_display_column": "description",
        "base_currency": "EUR",
        "links": [link("employee"), link("customer")],
        "columns": [
            column("work_date", "DATE"), column("description", "TEXT"),
            column("hours", "DECIMAL(8,2)"), column("cost", "MONEY", rounding=True, recompute=True),
            column("revenue", "MONEY", rounding=True, recompute=True),
            column("margin", "MONEY", rounding=True, recompute=True),
        ],
    },
]


def get(table: str, name: str) -> str:
    return f'(steel_get_column "{table}" "{name}")'


def aggregate(operation: str, table: str, name: str, via: str) -> str:
    return f'(steel_related_aggregate "{operation}" "{table}" "{name}" "{via}")'


def zero_money() -> str:
    return '(money-new "EUR" "0")'


SCRIPTS: list[tuple[str, str, str, str]] = [
    ("lead", "weighted_value", f'(money-div (money-mul {get("lead", "expected_value")} {get("lead", "probability")}) "100")', "Probability-weighted pipeline value"),
    ("sales_order_line", "gross", f'(money-mul {get("sales_order_line", "unit_price")} {get("sales_order_line", "quantity")})', "Gross line value"),
    ("sales_order_line", "discount_amount", f'(money-div (money-mul {get("sales_order_line", "gross")} {get("sales_order_line", "discount_rate")}) "100")', "Line discount"),
    ("sales_order_line", "net", f'(money-sub {get("sales_order_line", "gross")} {get("sales_order_line", "discount_amount")})', "Net line value"),
    ("sales_order_line", "tax", f'(money-div (money-mul {get("sales_order_line", "net")} {get("sales_order_line", "tax_rate")}) "100")', "Line VAT"),
    ("sales_order_line", "total", f'(money-add {get("sales_order_line", "net")} {get("sales_order_line", "tax")})', "Gross payable line value"),
    ("sales_order_line", "cost_total", f'(money-mul {get("product", "purchase_price")} {get("sales_order_line", "quantity")})', "Cost from product master"),
    ("sales_order_line", "margin", f'(money-sub {get("sales_order_line", "net")} {get("sales_order_line", "cost_total")})', "Line margin"),
    ("sales_order", "subtotal", f'(money-add {aggregate("sum", "sales_order_line", "net", "sales_order")} {zero_money()})', "Order net total"),
    ("sales_order", "tax_total", f'(money-add {aggregate("sum", "sales_order_line", "tax", "sales_order")} {zero_money()})', "Order VAT total"),
    ("sales_order", "total", f'(money-add {aggregate("sum", "sales_order_line", "total", "sales_order")} {zero_money()})', "Order payable total"),
    ("sales_order", "margin", f'(money-add {aggregate("sum", "sales_order_line", "margin", "sales_order")} {zero_money()})', "Order margin"),
    ("sales_invoice", "subtotal", get("sales_order", "subtotal"), "Copied order subtotal"),
    ("sales_invoice", "tax_total", get("sales_order", "tax_total"), "Copied order VAT"),
    ("sales_invoice", "total", get("sales_order", "total"), "Copied order total"),
    ("sales_invoice", "paid", f'(money-add {aggregate("sum", "customer_payment", "amount", "sales_invoice")} {zero_money()})', "Customer payments"),
    ("sales_invoice", "due", f'(money-sub {get("sales_invoice", "total")} {get("sales_invoice", "paid")})', "Customer outstanding balance"),
    ("purchase_order_line", "net", f'(money-mul {get("purchase_order_line", "unit_cost")} {get("purchase_order_line", "quantity")})', "Purchase line net"),
    ("purchase_order_line", "tax", f'(money-div (money-mul {get("purchase_order_line", "net")} {get("purchase_order_line", "tax_rate")}) "100")', "Purchase VAT"),
    ("purchase_order_line", "total", f'(money-add {get("purchase_order_line", "net")} {get("purchase_order_line", "tax")})', "Purchase line total"),
    ("purchase_order", "subtotal", f'(money-add {aggregate("sum", "purchase_order_line", "net", "purchase_order")} {zero_money()})', "Purchase net total"),
    ("purchase_order", "tax_total", f'(money-add {aggregate("sum", "purchase_order_line", "tax", "purchase_order")} {zero_money()})', "Purchase VAT total"),
    ("purchase_order", "total", f'(money-add {aggregate("sum", "purchase_order_line", "total", "purchase_order")} {zero_money()})', "Purchase payable total"),
    ("supplier_invoice", "subtotal", get("purchase_order", "subtotal"), "Copied purchase subtotal"),
    ("supplier_invoice", "tax_total", get("purchase_order", "tax_total"), "Copied purchase VAT"),
    ("supplier_invoice", "total", get("purchase_order", "total"), "Copied purchase total"),
    ("supplier_invoice", "paid", f'(money-add {aggregate("sum", "supplier_payment", "amount", "supplier_invoice")} {zero_money()})', "Supplier payments"),
    ("supplier_invoice", "due", f'(money-sub {get("supplier_invoice", "total")} {get("supplier_invoice", "paid")})', "Supplier outstanding balance"),
    ("stock_movement", "signed_quantity", f'(* {get("stock_movement", "quantity")} {get("stock_movement", "direction")})', "Signed stock quantity"),
    ("stock_movement", "value", f'(money-mul {get("stock_movement", "unit_cost")} {get("stock_movement", "quantity")})', "Movement value"),
    ("stock_position", "on_hand", f'(- {get("stock_position", "incoming_quantity")} {get("stock_position", "outgoing_quantity")})', "Current stock"),
    ("stock_position", "inventory_value", f'(money-mul {get("product", "purchase_price")} {get("stock_position", "on_hand")})', "Stock valuation"),
    ("expense", "total", f'(money-add {get("expense", "net")} {get("expense", "tax")})', "Expense total"),
    ("time_entry", "cost", f'(money-mul {get("employee", "hourly_cost")} {get("time_entry", "hours")})', "Labour cost"),
    ("time_entry", "revenue", f'(money-mul {get("customer", "service_rate")} {get("time_entry", "hours")})', "Billable revenue"),
    ("time_entry", "margin", f'(money-sub {get("time_entry", "revenue")} {get("time_entry", "cost")})', "Service margin"),
]


EMPLOYEES = [
    ("E001", "Marek Kováč", "owner-manager", "marek@malafirma.sk", "32.00"),
    ("E002", "Filip Novák", "accountant", "filip@malafirma.sk", "24.00"),
    ("E003", "Lucia Horváthová", "sales-support", "lucia@malafirma.sk", "22.00"),
    ("E004", "Peter Urban", "purchasing-warehouse", "peter@malafirma.sk", "21.00"),
    ("E005", "Anna Veselá", "service-technician", "anna@malafirma.sk", "26.00"),
]

CUSTOMERS = [
    ("C001", "Kaviareň U Mosta s.r.o.", "Bratislava", "50110001", "office@umosta.sk", "55.00"),
    ("C002", "Hotel Tatry s.r.o.", "Poprad", "50110002", "nakup@hoteltatry.sk", "62.00"),
    ("C003", "Pekáreň Ráno s.r.o.", "Trnava", "50110003", "info@pekarenrano.sk", "52.00"),
    ("C004", "Orion Office s.r.o.", "Košice", "50110004", "office@orion.sk", "58.00"),
    ("C005", "Zelený Dvor s.r.o.", "Nitra", "50110005", "prevadzka@zelenydvor.sk", "54.00"),
    ("C006", "Delta Servis s.r.o.", "Žilina", "50110006", "delta@servis.sk", "60.00"),
    ("C007", "Mestská Knižnica", "Banská Bystrica", "50110007", "ekonom@kniznica.sk", "48.00"),
    ("C008", "Studio Forma s.r.o.", "Prešov", "50110008", "hello@forma.sk", "57.00"),
]

SUPPLIERS = [
    ("S001", "TechDistrib s.r.o.", "Bratislava", "40120001", "sales@techdistrib.sk"),
    ("S002", "PrintPartner s.r.o.", "Trnava", "40120002", "objednavky@printpartner.sk"),
    ("S003", "OfficePlus s.r.o.", "Nitra", "40120003", "office@officeplus.sk"),
    ("S004", "CloudHost Europe s.r.o.", "Košice", "40120004", "billing@cloudhost.sk"),
]

PRODUCTS = [
    ("P001", "Wi-Fi router Pro", "goods", "ks", "58.00", "95.00", "20", "5"),
    ("P002", "Network switch 8-port", "goods", "ks", "42.00", "72.00", "20", "4"),
    ("P003", "Access point", "goods", "ks", "65.00", "110.00", "20", "4"),
    ("P004", "Thermal printer", "goods", "ks", "135.00", "219.00", "20", "2"),
    ("P005", "Receipt paper pack", "goods", "bal", "14.00", "24.00", "20", "10"),
    ("P006", "Laptop Business", "goods", "ks", "620.00", "790.00", "20", "2"),
    ("P007", "Monitor 27 inch", "goods", "ks", "175.00", "245.00", "20", "3"),
    ("P008", "Keyboard and mouse", "goods", "set", "28.00", "49.00", "20", "5"),
    ("P009", "Installation service", "service", "hod", "26.00", "55.00", "20", "0"),
    ("P010", "Remote support", "service", "hod", "22.00", "48.00", "20", "0"),
    ("P011", "Graphic design", "service", "hod", "24.00", "57.00", "20", "0"),
    ("P012", "Cloud backup yearly", "service", "rok", "72.00", "144.00", "20", "0"),
]

SALES = [
    (0, 2, [(0, "2", "0"), (2, "2", "5"), (8, "6", "0")]),
    (1, 2, [(3, "2", "3"), (4, "10", "0"), (9, "4", "0")]),
    (2, 2, [(0, "1", "0"), (4, "8", "0"), (8, "3", "0")]),
    (3, 0, [(5, "3", "7"), (6, "6", "5"), (7, "6", "0")]),
    (4, 2, [(1, "2", "0"), (2, "3", "4"), (8, "8", "0")]),
    (5, 0, [(5, "2", "5"), (6, "2", "0"), (9, "10", "10")]),
    (6, 2, [(3, "1", "0"), (7, "2", "0"), (10, "12", "5")]),
    (7, 2, [(0, "2", "0"), (11, "2", "0"), (9, "5", "0")]),
]

PURCHASES = [
    (0, 3, [(0, "12"), (1, "10"), (2, "10")]),
    (1, 3, [(3, "5"), (4, "40")]),
    (2, 1, [(5, "4"), (6, "8"), (7, "12")]),
    (3, 1, [(11, "10")]),
]


class Grpcurl:
    def __init__(self, executable: str, server: str, proto_dir: Path) -> None:
        self.executable = executable
        self.server = server
        self.proto_dir = proto_dir

    def call(self, proto: str, method: str, data: dict[str, Any], token: str = "") -> dict[str, Any]:
        command = [
            self.executable, "-plaintext", "-import-path", str(self.proto_dir),
            "-proto", proto, "-d", "@",
        ]
        if token:
            command.extend(["-H", f"authorization: Bearer {token}"])
        command.extend([self.server, method])
        completed = subprocess.run(
            command,
            input=json.dumps(data, ensure_ascii=False),
            text=True,
            capture_output=True,
            check=False,
        )
        if completed.returncode != 0:
            detail = completed.stderr.strip() or completed.stdout.strip()
            raise RuntimeError(f"{method} failed: {detail}")
        return json.loads(completed.stdout or "{}")


class Bootstrap:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        repo_root = Path(__file__).resolve().parents[2]
        self.grpc = Grpcurl(args.grpcurl, args.server, repo_root / "common" / "proto")
        self.state_path = Path(args.state_file)
        self.state: dict[str, Any] = {
            "profile": args.profile, "server": args.server, "rows": {}, "tables": {}, "scripts": {}
        }
        self.admin_token = ""
        self.accountant_token = ""
        self.expected: dict[tuple[str, int], dict[str, str]] = {}

    def save(self) -> None:
        temporary = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        temporary.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        temporary.replace(self.state_path)

    def login(self, identifier: str, password: str) -> str:
        response = self.grpc.call(
            "auth.proto", "komp_ac.auth.AuthService/Login",
            {"identifier": identifier, "password": password},
        )
        return str(response["accessToken"])

    def start(self) -> None:
        existed = self.state_path.exists()
        if existed and not self.args.resume:
            raise RuntimeError(f"State file {self.state_path} exists; pass --resume to continue")
        if existed:
            self.state = json.loads(self.state_path.read_text(encoding="utf-8"))
            if self.state.get("profile") != self.args.profile:
                raise RuntimeError("State file belongs to a different profile")
            if self.state.get("server") != self.args.server:
                raise RuntimeError("State file belongs to a different gRPC server")

        self.admin_token = self.login(self.args.admin_user, self.args.admin_password)
        self.accountant_token = self.login(self.args.accountant_user, self.args.accountant_password)
        tree = self.grpc.call(
            "table_definition.proto",
            "komp_ac.table_definition.TableDefinition/GetProfileTree",
            {}, self.admin_token,
        )
        profile_exists = any(item.get("name") == self.args.profile for item in tree.get("profiles", []))
        if profile_exists and not existed:
            raise RuntimeError(
                f"Profile {self.args.profile!r} already exists and no matching state file was found; refusing to modify it"
            )
        if not existed:
            self.save()

    def create_tables(self) -> None:
        tree = self.grpc.call(
            "table_definition.proto",
            "komp_ac.table_definition.TableDefinition/GetProfileTree",
            {}, self.admin_token,
        )
        profile = next(
            (item for item in tree.get("profiles", []) if item.get("name") == self.args.profile),
            None,
        )
        existing = {
            item["name"]: int(item["id"])
            for item in (profile or {}).get("tables", [])
            if item.get("tableKind") == "dynamic"
        }
        for definition in TABLES:
            name = definition["table_name"]
            if name in existing:
                self.state["tables"][name] = existing[name]
                self.save()
                continue
            request = {"profile_name": self.args.profile, **definition}
            self.grpc.call(
                "table_definition.proto",
                "komp_ac.table_definition.TableDefinition/PostTableDefinition",
                request, self.admin_token,
            )
            self.state["tables"][name] = 0
            self.save()

        tree = self.grpc.call(
            "table_definition.proto",
            "komp_ac.table_definition.TableDefinition/GetProfileTree",
            {}, self.admin_token,
        )
        profile = next(item for item in tree["profiles"] if item["name"] == self.args.profile)
        ids = {item["name"]: int(item["id"]) for item in profile["tables"]}
        missing = [table["table_name"] for table in TABLES if table["table_name"] not in ids]
        if missing:
            raise RuntimeError(f"Created profile is missing tables: {', '.join(missing)}")
        self.state["tables"].update({name: ids[name] for name in self.state["tables"]})
        self.save()

    def create_scripts(self) -> None:
        for table, target, script, description in SCRIPTS:
            key = f"{table}.{target}"
            if key in self.state["scripts"]:
                continue
            response = self.grpc.call(
                "table_script.proto",
                "komp_ac.table_script.TableScript/PostTableScript",
                {
                    "table_definition_id": self.state["tables"][table],
                    "target_column": target,
                    "script": script,
                    "description": description,
                },
                self.admin_token,
            )
            self.state["scripts"][key] = int(response["id"])
            self.save()

    def insert(self, key: str, table: str, data: dict[str, Any]) -> int:
        stored = self.state["rows"].get(key)
        if stored is not None:
            return int(stored)
        response = self.grpc.call(
            "tables_data.proto", "komp_ac.tables_data.TablesData/PostTableData",
            {"profile_name": self.args.profile, "table_name": table, "data": data},
            self.accountant_token,
        )
        row_id = int(response["insertedId"])
        self.state["rows"][key] = row_id
        self.save()
        return row_id

    def populate(self) -> None:
        employee_ids = []
        for code, name, role, email, hourly_cost in EMPLOYEES:
            employee_ids.append(self.insert(f"employee:{code}", "employee", {
                "code": code, "name": name, "role": role, "email": email,
                "hourly_cost": money(hourly_cost),
            }))

        customer_ids = []
        for code, name, city, ico, email, rate in CUSTOMERS:
            customer_ids.append(self.insert(f"customer:{code}", "customer", {
                "code": code, "name": name, "city": city, "ico": ico, "email": email,
                "service_rate": money(rate),
            }))

        supplier_ids = []
        for code, name, city, ico, email in SUPPLIERS:
            supplier_ids.append(self.insert(f"supplier:{code}", "supplier", {
                "code": code, "name": name, "city": city, "ico": ico, "email": email,
            }))

        product_ids = []
        for sku, name, kind, unit, purchase, sale, tax_rate, reorder in PRODUCTS:
            product_ids.append(self.insert(f"product:{sku}", "product", {
                "sku": sku, "name": name, "kind": kind, "unit": unit,
                "purchase_price": money(purchase), "sale_price": money(sale),
                "tax_rate": number(tax_rate), "reorder_level": number(reorder),
            }))

        lead_specs = [
            ("L001", "Bistro Dunaj", "Jana Malá", "qualified", "75", "2400"),
            ("L002", "Wellness Lipa", "Tomáš Bielik", "proposal", "60", "4800"),
            ("L003", "Ateliér Sever", "Eva Poláková", "new", "30", "1200"),
            ("L004", "Reštaurácia Mlyn", "Ivan Krištof", "won", "100", "3200"),
            ("L005", "Kvetinárstvo Iris", "Mária Šimková", "lost", "0", "900"),
            ("L006", "Penzión Harmónia", "Róbert Blaško", "negotiation", "80", "5600"),
        ]
        for index, (code, company, contact, status, probability, expected) in enumerate(lead_specs):
            weighted = Decimal(expected) * Decimal(probability) / HUNDRED
            self.insert(f"lead:{code}", "lead", {
                "employee_id": employee_ids[2 if index != 3 else 0], "code": code,
                "company_name": company, "contact_name": contact, "status": status,
                "probability": number(probability), "expected_value": money(expected),
                "weighted_value": money(weighted),
            })

        order_totals: list[dict[str, Decimal]] = []
        order_ids: list[int] = []
        sales_quantities = [ZERO for _ in PRODUCTS]
        for order_index, (customer_index, employee_index, lines) in enumerate(SALES, start=1):
            number_code = f"SO-2026-{order_index:03d}"
            order_id = self.insert(f"sales_order:{number_code}", "sales_order", {
                "customer_id": customer_ids[customer_index], "employee_id": employee_ids[employee_index],
                "number": number_code, "order_date": f"2026-{order_index + 1:02d}-05",
                "status": "completed" if order_index <= 6 else "invoiced",
                "subtotal": "0.00", "tax_total": "0.00", "total": "0.00", "margin": "0.00",
            })
            order_ids.append(order_id)
            totals = {"subtotal": ZERO, "tax_total": ZERO, "total": ZERO, "margin": ZERO}
            for line_index, (product_index, quantity, discount_rate) in enumerate(lines, start=1):
                product = PRODUCTS[product_index]
                qty = Decimal(quantity)
                price = Decimal(product[5])
                cost = Decimal(product[4])
                discount = Decimal(discount_rate)
                tax_rate = Decimal(product[6])
                gross = price * qty
                discount_amount = gross * discount / HUNDRED
                net = gross - discount_amount
                tax = net * tax_rate / HUNDRED
                total = net + tax
                cost_total = cost * qty
                margin_value = net - cost_total
                self.insert(f"sales_order_line:{number_code}:{line_index}", "sales_order_line", {
                    "sales_order_id": order_id, "product_id": product_ids[product_index],
                    "description": product[1], "quantity": number(qty), "unit_price": money(price),
                    "discount_rate": number(discount), "tax_rate": number(tax_rate),
                    "gross": money(gross), "discount_amount": money(discount_amount), "net": money(net),
                    "tax": money(tax), "total": money(total), "cost_total": money(cost_total),
                    "margin": money(margin_value),
                })
                sales_quantities[product_index] += qty
                totals["subtotal"] += net
                totals["tax_total"] += tax
                totals["total"] += total
                totals["margin"] += margin_value
            order_totals.append(totals)
            self.expected[("sales_order", order_id)] = {name: money(value) for name, value in totals.items()}

        invoice_ids = []
        payment_ratios = [Decimal("1"), Decimal("0.5"), ZERO, Decimal("1"), Decimal("0.75"), Decimal("1"), ZERO, Decimal("0.4")]
        for index, order_id in enumerate(order_ids, start=1):
            invoice_number = f"INV-2026-{index:03d}"
            totals = order_totals[index - 1]
            ratio = payment_ratios[index - 1]
            paid = totals["total"] * ratio
            invoice_id = self.insert(f"sales_invoice:{invoice_number}", "sales_invoice", {
                "sales_order_id": order_id, "customer_id": customer_ids[SALES[index - 1][0]],
                "number": invoice_number, "issue_date": f"2026-{index + 1:02d}-08",
                "due_date": f"2026-{index + 1:02d}-22", "status": "issued",
                "subtotal": money(totals["subtotal"]), "tax_total": money(totals["tax_total"]),
                "total": money(totals["total"]), "paid": "0.00", "due": money(totals["total"]),
            })
            invoice_ids.append(invoice_id)
            if paid > ZERO:
                self.insert(f"customer_payment:{invoice_number}", "customer_payment", {
                    "sales_invoice_id": invoice_id, "reference": f"PAY-{index:03d}",
                    "payment_date": f"2026-{index + 1:02d}-18", "method": "bank-transfer",
                    "amount": money(paid),
                })
            self.expected[("sales_invoice", invoice_id)] = {
                "total": money(totals["total"]), "paid": money(paid), "due": money(totals["total"] - paid),
            }

        purchase_ids = []
        purchase_totals: list[dict[str, Decimal]] = []
        purchase_quantities = [ZERO for _ in PRODUCTS]
        for index, (supplier_index, employee_index, lines) in enumerate(PURCHASES, start=1):
            po_number = f"PO-2026-{index:03d}"
            po_id = self.insert(f"purchase_order:{po_number}", "purchase_order", {
                "supplier_id": supplier_ids[supplier_index], "employee_id": employee_ids[employee_index],
                "number": po_number, "order_date": f"2026-0{index}-03", "status": "received",
                "subtotal": "0.00", "tax_total": "0.00", "total": "0.00",
            })
            purchase_ids.append(po_id)
            totals = {"subtotal": ZERO, "tax_total": ZERO, "total": ZERO}
            for line_index, (product_index, quantity) in enumerate(lines, start=1):
                product = PRODUCTS[product_index]
                qty = Decimal(quantity)
                unit_cost = Decimal(product[4])
                tax_rate = Decimal(product[6])
                net = unit_cost * qty
                tax = net * tax_rate / HUNDRED
                total = net + tax
                self.insert(f"purchase_order_line:{po_number}:{line_index}", "purchase_order_line", {
                    "purchase_order_id": po_id, "product_id": product_ids[product_index],
                    "description": product[1], "quantity": number(qty), "unit_cost": money(unit_cost),
                    "tax_rate": number(tax_rate), "net": money(net), "tax": money(tax), "total": money(total),
                })
                purchase_quantities[product_index] += qty
                totals["subtotal"] += net
                totals["tax_total"] += tax
                totals["total"] += total
            purchase_totals.append(totals)
            self.expected[("purchase_order", po_id)] = {name: money(value) for name, value in totals.items()}

        supplier_payment_ratios = [Decimal("1"), Decimal("0.5"), ZERO, Decimal("1")]
        for index, po_id in enumerate(purchase_ids, start=1):
            number_code = f"SUP-INV-2026-{index:03d}"
            totals = purchase_totals[index - 1]
            ratio = supplier_payment_ratios[index - 1]
            paid = totals["total"] * ratio
            invoice_id = self.insert(f"supplier_invoice:{number_code}", "supplier_invoice", {
                "purchase_order_id": po_id, "supplier_id": supplier_ids[PURCHASES[index - 1][0]],
                "number": number_code, "issue_date": f"2026-0{index}-10",
                "due_date": f"2026-0{index}-24", "status": "received",
                "subtotal": money(totals["subtotal"]), "tax_total": money(totals["tax_total"]),
                "total": money(totals["total"]), "paid": "0.00", "due": money(totals["total"]),
            })
            if paid > ZERO:
                self.insert(f"supplier_payment:{number_code}", "supplier_payment", {
                    "supplier_invoice_id": invoice_id, "reference": f"SUP-PAY-{index:03d}",
                    "payment_date": f"2026-0{index}-20", "method": "bank-transfer", "amount": money(paid),
                })
            self.expected[("supplier_invoice", invoice_id)] = {
                "total": money(totals["total"]), "paid": money(paid), "due": money(totals["total"] - paid),
            }

        incoming = [Decimal("20") + index for index in range(len(PRODUCTS))]
        outgoing = list(sales_quantities)
        for index, product in enumerate(PRODUCTS):
            opening = incoming[index]
            self.insert(f"stock_movement:OPEN:{product[0]}", "stock_movement", {
                "product_id": product_ids[index], "employee_id": employee_ids[3],
                "reference": f"OPEN-{product[0]}", "movement_date": "2026-01-01", "kind": "opening",
                "direction": "1", "quantity": number(opening), "unit_cost": money(product[4]),
                "signed_quantity": number(opening), "value": money(Decimal(product[4]) * opening),
            })
            if purchase_quantities[index] > ZERO:
                qty = purchase_quantities[index]
                incoming[index] += qty
                self.insert(f"stock_movement:BUY:{product[0]}", "stock_movement", {
                    "product_id": product_ids[index], "employee_id": employee_ids[3],
                    "reference": f"BUY-{product[0]}", "movement_date": "2026-04-15", "kind": "purchase-receipt",
                    "direction": "1", "quantity": number(qty), "unit_cost": money(product[4]),
                    "signed_quantity": number(qty), "value": money(Decimal(product[4]) * qty),
                })
            if outgoing[index] > ZERO:
                qty = outgoing[index]
                self.insert(f"stock_movement:SALE:{product[0]}", "stock_movement", {
                    "product_id": product_ids[index], "employee_id": employee_ids[3],
                    "reference": f"SALE-{product[0]}", "movement_date": "2026-09-30", "kind": "sale-issue",
                    "direction": "-1", "quantity": number(qty), "unit_cost": money(product[4]),
                    "signed_quantity": number(-qty), "value": money(Decimal(product[4]) * qty),
                })
            on_hand = incoming[index] - outgoing[index]
            position_id = self.insert(f"stock_position:{product[0]}", "stock_position", {
                "product_id": product_ids[index], "label": f"Main warehouse / {product[1]}",
                "incoming_quantity": number(incoming[index]), "outgoing_quantity": number(outgoing[index]),
                "on_hand": number(on_hand), "inventory_value": money(Decimal(product[4]) * on_hand),
            })
            self.expected[("stock_position", position_id)] = {
                "on_hand": number(on_hand), "inventory_value": money(Decimal(product[4]) * on_hand),
            }

        expense_specs = [
            ("2026-01-12", "rent", "Office rent January", "650", "130", 2),
            ("2026-02-12", "rent", "Office rent February", "650", "130", 2),
            ("2026-03-08", "software", "Accounting software", "120", "24", 3),
            ("2026-04-04", "marketing", "Local campaign", "300", "60", 1),
            ("2026-05-18", "travel", "Customer installation travel", "95", "19", 0),
            ("2026-06-11", "utilities", "Internet and electricity", "180", "36", 2),
            ("2026-07-09", "training", "Technical training", "420", "84", 0),
            ("2026-08-15", "office", "Office supplies", "85", "17", 2),
        ]
        for index, (date, category, description, net, tax, supplier_index) in enumerate(expense_specs, start=1):
            self.insert(f"expense:{index}", "expense", {
                "employee_id": employee_ids[1], "supplier_id": supplier_ids[supplier_index],
                "expense_date": date, "category": category, "description": description,
                "net": money(net), "tax": money(tax), "total": money(Decimal(net) + Decimal(tax)),
            })

        hours_values = ["2.5", "4", "3", "6", "1.5", "5", "2", "7", "3.5", "4.5", "2", "6.5"]
        for index, hours in enumerate(hours_values, start=1):
            employee_index = 4 if index % 3 else 2
            customer_index = (index - 1) % len(CUSTOMERS)
            cost = Decimal(EMPLOYEES[employee_index][4]) * Decimal(hours)
            revenue = Decimal(CUSTOMERS[customer_index][5]) * Decimal(hours)
            self.insert(f"time_entry:{index}", "time_entry", {
                "employee_id": employee_ids[employee_index], "customer_id": customer_ids[customer_index],
                "work_date": f"2026-{index:02d}-14", "description": f"Customer service visit {index}",
                "hours": number(hours), "cost": money(cost), "revenue": money(revenue),
                "margin": money(revenue - cost),
            })

    def verify(self) -> None:
        failures = []
        for (table, row_id), expected in self.expected.items():
            response = self.grpc.call(
                "tables_data.proto", "komp_ac.tables_data.TablesData/GetTableData",
                {"profile_name": self.args.profile, "table_name": table, "id": row_id},
                self.accountant_token,
            )
            actual = response.get("data", {})
            for field, expected_value in expected.items():
                actual_value = actual.get(field, "")
                try:
                    equal = Decimal(actual_value) == Decimal(expected_value)
                except Exception:
                    equal = actual_value == expected_value
                if not equal:
                    failures.append(f"{table}:{row_id}.{field}: expected {expected_value}, got {actual_value}")
        if failures:
            raise RuntimeError("Verification failed:\n" + "\n".join(failures))

    def run(self) -> None:
        self.start()
        self.create_tables()
        self.create_scripts()
        self.populate()
        self.verify()
        # TODO(invoice-pdf): Once the document/PDF infrastructure is complete,
        # generate and verify a PDF for every sales_invoice and supplier_invoice.
        # Update the corresponding invoice PDF test before running that test.
        print(f"Created and verified deterministic company profile {self.args.profile!r}.")
        print(f"Rows tracked: {len(self.state['rows'])}; scripts: {len(self.state['scripts'])}.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", default="[::1]:50051")
    parser.add_argument("--profile", default="small_company_2026")
    parser.add_argument("--grpcurl", default="grpcurl")
    parser.add_argument("--admin-user", default="admin")
    parser.add_argument("--admin-password", default="")
    parser.add_argument("--accountant-user", default="filipko")
    parser.add_argument("--accountant-password", default="")
    parser.add_argument("--state-file", default="small_company_2026.bootstrap-state.json")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.dry_run:
        print(f"Profile: {args.profile}")
        print(f"Tables: {len(TABLES)}; Steel scripts: {len(SCRIPTS)}")
        print("No API calls were made.")
        return 0
    try:
        Bootstrap(args).run()
    except (RuntimeError, KeyError, json.JSONDecodeError) as error:
        print(f"bootstrap failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
