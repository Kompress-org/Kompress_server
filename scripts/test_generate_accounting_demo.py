#!/usr/bin/env python3
"""Artifact-free regression tests for the offline accounting fixture."""

import csv
import json
import tempfile
import unittest
from collections import defaultdict
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from generate_accounting_demo import Book, Side, generate, review, validate, write_files


class AccountingDemoTests(unittest.TestCase):
    def test_every_journal_balances_and_only_named_leaves_are_posted(self):
        accounts, journals = generate()
        paths = {account.path for account in accounts}
        parents = {path.rsplit("/", 1)[0] for path in paths if "/" in path}
        self.assertTrue(parents <= paths)
        self.assertGreater(len(parents), 20)
        self.assertEqual({j.book for j in journals}, set(Book))
        used = set()
        for journal in journals:
            self.assertLessEqual(len(journal.name), 10)
            self.assertEqual(sum(p.amount for p in journal.postings if p.side is Side.DEBIT),
                             sum(p.amount for p in journal.postings if p.side is Side.CREDIT))
            for posting in journal.postings:
                self.assertIn(posting.account, paths - parents)
                self.assertGreaterEqual(len(posting.account.split("/")), 4)
                used.add(posting.account)
        self.assertEqual(used, paths - parents)
        for account in accounts:
            if account.path in used:
                self.assertIsNotNone(account.classification)
                self.assertNotEqual(account.side, Side.EITHER)

    def test_invoice_settlements_and_stock_refer_to_the_actual_source(self):
        _, journals = generate()
        by_name = {j.name: j for j in journals}
        settled = defaultdict(Decimal)
        saw_partial = False
        for journal in journals:
            if journal.book is Book.BANK and journal.document != journal.name:
                source = by_name[journal.document]
                self.assertLessEqual(source.day, journal.day)
                self.assertIn(source.book, (Book.SALES, Book.PURCHASES, Book.PAYROLL))
                if source.book in (Book.SALES, Book.PURCHASES):
                    control = next(p for p in source.postings if p.account.startswith(("3/31/311/", "3/32/321/")))
                    payment = next(p for p in journal.postings if p.account == control.account)
                    self.assertNotEqual(payment.side, control.side)
                    settled[source.name] += payment.amount
                    self.assertLessEqual(settled[source.name], control.amount)
                    saw_partial |= settled[source.name] < control.amount
            if journal.book is Book.INVENTORY:
                source = by_name[journal.document]
                self.assertIs(source.book, Book.SALES)
                self.assertEqual(source.day, journal.day)
                revenue = next(p for p in source.postings if p.account.startswith("6/60/604/"))
                stock = next(p for p in journal.postings if p.account.startswith("1/13/132/"))
                self.assertEqual(stock.account.split("/")[-1], revenue.account.split("/")[-1])
                self.assertEqual(stock.amount * 3, revenue.amount * 2)
        self.assertTrue(saw_partial)
        sales = [j for j in journals if j.book is Book.SALES]
        self.assertTrue(any(j.name not in settled for j in sales))

    def test_cash_bank_stock_and_control_accounts_have_plausible_balances(self):
        _, journals = generate()
        balances = defaultdict(Decimal)
        for journal in journals:
            for posting in journal.postings:
                balances[posting.account] += posting.amount if posting.side is Side.DEBIT else -posting.amount
            for path, balance in balances.items():
                if path.startswith(("2/21/211/", "2/22/221/", "1/13/132/", "3/31/311/")):
                    self.assertGreaterEqual(balance, 0, (journal.name, path))
                if path.startswith(("3/32/321/", "3/33/331/", "3/33/336/", "3/34/342/")):
                    self.assertLessEqual(balance, 0, (journal.name, path))
        self.assertEqual(balances["0/02/022/001"], Decimal("12000"))
        self.assertEqual(balances["0/08/082/001"], Decimal("-2400"))
        self.assertEqual(balances["3/33/331/001"], Decimal("-1500"))
        self.assertEqual(balances["3/33/336/001"], Decimal("-2910"))

    def test_rollups_do_not_double_count_and_csv_matches_import_rows(self):
        accounts, journals = generate(months=2)
        report = review(accounts, journals)
        totals = {a["path"]: a for a in report["accounts"]}
        for account in report["accounts"]:
            children = [a for a in report["accounts"] if a["parent"] == account["path"]]
            if children:
                for key in ("debit_with_descendants", "credit_with_descendants"):
                    self.assertEqual(Decimal(account[key]), sum(Decimal(a[key]) for a in children))
        self.assertEqual(sum(Decimal(a["net_debit_with_descendants"]) for a in totals.values() if a["parent"] is None), 0)
        with tempfile.TemporaryDirectory(prefix="kompress-accounting-demo-test-", dir="/tmp") as tmp:
            output = Path(tmp).resolve()
            self.assertEqual(output.parent, Path("/tmp").resolve())
            write_files(output, accounts, journals)
            for table in ("Uc_Osnova", "Uctovnictvo"):
                payload = json.loads((output / f"{table}.json").read_text())
                with (output / f"{table}.csv").open(newline="") as handle:
                    rows = list(csv.DictReader(handle))
                expected = [{k: "" if v is None else v for k, v in row["data"].items()}
                            for row in payload["rows"]]
                self.assertEqual(rows, expected)
                self.assertTrue(all("Firma" not in row for row in rows))
            self.assertEqual(json.loads((output / "review.json").read_text()), report)
            with self.assertRaisesRegex(ValueError, "already exist"):
                write_files(output, accounts, journals)

    def test_generation_is_deterministic_and_rejects_invalid_journals(self):
        self.assertEqual(generate(2027, 3), generate(2027, 3))
        for year, months in ((1999, 12), (2100, 12), (2026, 0), (2026, 13)):
            with self.assertRaises(ValueError):
                generate(year, months)
        accounts, journals = generate(months=1)
        first = journals[0]
        changed = replace(first.postings[0], amount=first.postings[0].amount + 1)
        with self.assertRaisesRegex(ValueError, "Unbalanced"):
            validate(accounts, [replace(first, postings=(changed,) + first.postings[1:])])
        changed = replace(first.postings[0], account="2/22/221")
        with self.assertRaisesRegex(ValueError, "known leaf"):
            validate(accounts, [replace(first, postings=(changed,) + first.postings[1:])])


if __name__ == "__main__":
    unittest.main()
