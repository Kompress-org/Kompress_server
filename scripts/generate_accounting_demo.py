#!/usr/bin/env python3
"""Generate an offline accounting fixture for the Uc_Osnova/Uctovnictvo blueprint."""

from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
from pathlib import Path


class Side(Enum):
    DEBIT = "debit"
    CREDIT = "credit"
    EITHER = "either"


class StatementClass(Enum):
    ASSET = "A"
    LIABILITY = "P"
    EXPENSE = "N"
    REVENUE = "V"


class Book(Enum):
    CAPITAL = ("ZI", "Základné imanie")
    SALES = ("VF", "Vydané faktúry")
    PURCHASES = ("DF", "Prijaté faktúry")
    BANK = ("BV", "Banka")
    CASH = ("PD", "Pokladňa")
    INVENTORY = ("SK", "Sklad")
    PAYROLL = ("MZ", "Mzdy")
    DEPRECIATION = ("OD", "Odpisy")


def money(value: Decimal | int | str) -> str:
    return format(Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), ".2f")


@dataclass(frozen=True)
class Account:
    path: str
    name: str
    side: Side
    classification: StatementClass | None

    def row(self) -> dict:
        return {"data": {
            "C.Uctu": self.path, "Mena": "EUR", "Nazov": self.name,
            "Strana": self.side.value,
            "APNV": self.classification.value if self.classification else None,
        }}


@dataclass(frozen=True)
class Posting:
    account: str
    side: Side
    amount: Decimal


@dataclass(frozen=True)
class Journal:
    name: str
    book: Book
    day: date
    description: str
    document: str
    centre: str
    postings: tuple[Posting, ...]

    def rows(self) -> list[dict]:
        return [{"data": {
            "C.Dokladu": self.name, "Datum": self.day.isoformat(),
            "C.Uctu": posting.account,
            "MD": money(posting.amount) if posting.side is Side.DEBIT else "0.00",
            "D": money(posting.amount) if posting.side is Side.CREDIT else "0.00",
            "C.Faktury": self.document, "Obsah": self.description,
            "Stredisko": self.centre, "Identifikator": f"{self.name}-{index:02}",
            "Poznamka": self.book.value[1],
        }, "account_match": "IMPORT_ACCOUNT_MATCH_PATH"}
            for index, posting in enumerate(self.postings, 1)]


CUSTOMERS = ("Tatran servis", "Orava dielňa", "Dunaj obchod", "Liptov technika", "Nitra montáž", "Spiš výroba")
SUPPLIERS = ("Veľkoobchod súčiastky", "Materiál servis", "Prenájom dielne", "Energia prevádzky")
CENTRES = ("SERVIS", "PREDAJ", "SPRAVA")


def chart() -> list[Account]:
    accounts: dict[str, Account] = {}

    def branch(path, name, classification=None, side=Side.EITHER):
        accounts[path] = Account(path, name, side, classification)

    for path, name in (("0", "Dlhodobý majetok"), ("1", "Zásoby"),
                       ("2", "Finančné účty"), ("3", "Zúčtovacie vzťahy"),
                       ("4", "Vlastné imanie"), ("5", "Náklady"), ("6", "Výnosy")):
        branch(path, name)
    for path, name in (("0/02", "Hmotný majetok"), ("0/08", "Oprávky"),
                       ("1/13", "Tovar"), ("2/21", "Peniaze"), ("2/22", "Bankové účty"),
                       ("3/31", "Pohľadávky"), ("3/32", "Záväzky"),
                       ("3/33", "Zúčtovanie so zamestnancami"), ("3/34", "Dane"),
                       ("4/41", "Základné imanie"), ("5/50", "Spotrebované nákupy"),
                       ("5/51", "Služby"), ("5/52", "Osobné náklady"),
                       ("5/55", "Odpisy"), ("6/60", "Tržby")):
        branch(path, name)

    definitions = (
        ("0/02/022", "Samostatné hnuteľné veci", StatementClass.ASSET, Side.DEBIT, ("Dielenské zariadenie",)),
        ("0/08/082", "Oprávky k zariadeniu", StatementClass.ASSET, Side.CREDIT, ("Dielenské zariadenie",)),
        ("1/13/132", "Tovar na sklade", StatementClass.ASSET, Side.DEBIT, ("Náhradné diely", "Montážne súpravy")),
        ("2/21/211", "Pokladnica", StatementClass.ASSET, Side.DEBIT, ("Prevádzka", "Predajňa")),
        ("2/22/221", "Bankové účty", StatementClass.ASSET, Side.DEBIT, ("Prevádzkový účet EUR", "Rezervný účet EUR")),
        ("3/31/311", "Odberatelia", StatementClass.ASSET, Side.DEBIT, CUSTOMERS),
        ("3/32/321", "Dodávatelia", StatementClass.LIABILITY, Side.CREDIT, SUPPLIERS + ("Dodávateľ zariadenia",)),
        ("3/33/331", "Zamestnanci", StatementClass.LIABILITY, Side.CREDIT, CENTRES),
        ("3/33/336", "Sociálne a zdravotné poistenie", StatementClass.LIABILITY, Side.CREDIT, ("Poistné",)),
        ("3/34/342", "Ostatné priame dane", StatementClass.LIABILITY, Side.CREDIT, ("Preddavky zo mzdy",)),
        ("3/34/343", "Daň z pridanej hodnoty", None, Side.EITHER, ()),
        ("4/41/411", "Základné imanie", StatementClass.LIABILITY, Side.CREDIT, ("Vklad spoločníka",)),
        ("5/50/501", "Spotreba materiálu", StatementClass.EXPENSE, Side.DEBIT, ("Dielňa", "Kancelária")),
        ("5/50/502", "Spotreba energie", StatementClass.EXPENSE, Side.DEBIT, ("Elektrina",)),
        ("5/50/504", "Predaný tovar", StatementClass.EXPENSE, Side.DEBIT, ("Náhradné diely", "Montážne súpravy")),
        ("5/51/518", "Ostatné služby", StatementClass.EXPENSE, Side.DEBIT, ("Nájom",)),
        ("5/52/521", "Mzdové náklady", StatementClass.EXPENSE, Side.DEBIT, CENTRES),
        ("5/52/524", "Zákonné sociálne poistenie", StatementClass.EXPENSE, Side.DEBIT, CENTRES),
        ("5/55/551", "Odpisy majetku", StatementClass.EXPENSE, Side.DEBIT, ("Dielenské zariadenie",)),
        ("6/60/602", "Tržby z predaja služieb", StatementClass.REVENUE, Side.CREDIT, ("Opravy", "Montáže", "Údržba")),
        ("6/60/604", "Tržby za tovar", StatementClass.REVENUE, Side.CREDIT, ("Náhradné diely", "Montážne súpravy")),
    )
    for path, name, classification, side, leaves in definitions:
        branch(path, name, classification, side)
        for index, leaf in enumerate(leaves, 1):
            branch(f"{path}/{index:03}", leaf, classification, side)
    branch("3/34/343/001", "DPH na vstupe", StatementClass.ASSET, Side.DEBIT)
    branch("3/34/343/002", "DPH na výstupe", StatementClass.LIABILITY, Side.CREDIT)
    return sorted(accounts.values(), key=lambda account: account.path)


def generate(year: int = 2026, months: int = 12) -> tuple[list[Account], list[Journal]]:
    if not 2000 <= year <= 2099 or not 1 <= months <= 12:
        raise ValueError("Year must be 2000..2099 and months must be 1..12")
    journals: list[Journal] = []
    sequences: dict[tuple[Book, int], int] = defaultdict(int)
    bank = "2/22/221/001"

    def post(book, month, day, description, debits, credits, document="", centre="SPRAVA"):
        sequences[book, month] += 1
        name = f"{book.value[0]}{year % 100:02}{month:02}{sequences[book, month]:03}"
        postings = tuple(Posting(account, side, Decimal(money(amount)))
                         for side, entries in ((Side.DEBIT, debits), (Side.CREDIT, credits))
                         for account, amount in entries)
        journals.append(Journal(name, book, date(year, month, day), description,
                                document or name, centre, postings))
        return name

    post(Book.CAPITAL, 1, 1, "Splatenie základného imania na bankový účet",
         [(bank, 100000)], [("4/41/411/001", 100000)])
    post(Book.BANK, 1, 2, "Prevod na rezervný účet",
         [("2/22/221/002", 10000)], [(bank, 10000)])
    equipment = post(Book.PURCHASES, 1, 3, "Nákup dielenského zariadenia",
                     [("0/02/022/001", 12000), ("3/34/343/001", 2760)],
                     [("3/32/321/005", 14760)])
    post(Book.BANK, 1, 4, "Úhrada zariadenia", [("3/32/321/005", 14760)],
         [(bank, 14760)], equipment)

    for month in range(1, months + 1):
        for index in (1, 2):
            cash = f"2/21/211/{index:03}"
            post(Book.BANK, month, 5, "Výber hotovosti do pokladnice",
                 [(cash, 400)], [(bank, 400)])
            post(Book.CASH, month, 6, "Nákup spotrebného materiálu v hotovosti",
                 [(f"5/50/501/{index:03}", 100), ("3/34/343/001", 23)], [(cash, 123)])
        for index, (target, net) in enumerate((("1/13/132/001", 2400),
                                              ("1/13/132/002", 1600),
                                              ("5/51/518/001", 900),
                                              ("5/50/502/001", 180 + month * 5)), 1):
            supplier = f"3/32/321/{index:03}"
            tax = Decimal(money(Decimal(net) * Decimal("0.23")))
            total = net + tax
            invoice = post(Book.PURCHASES, month, 5, f"{SUPPLIERS[index - 1]} – mesačná faktúra",
                           [(target, net), ("3/34/343/001", tax)], [(supplier, total)])
            if month < months or index % 2 == 0:
                post(Book.BANK, month, 20, f"Úhrada dodávateľovi {SUPPLIERS[index - 1]}",
                     [(supplier, total)], [(bank, total)], invoice)
        for index, customer in enumerate(CUSTOMERS, 1):
            receivable = f"3/31/311/{index:03}"
            service_net = Decimal(1100 + month * 45 + index * 90)
            service_account = f"6/60/602/{1 + (index - 1) % 3:03}"
            goods_index = 1 + (index - 1) % 2
            quantity = 2 + index
            goods_net = Decimal(quantity * 120)
            tax = Decimal(money((service_net + goods_net) * Decimal("0.23")))
            total = service_net + goods_net + tax
            invoice = post(Book.SALES, month, 10 + index, f"{customer} – servis a náhradné diely",
                           [(receivable, total)], [(service_account, service_net),
                            (f"6/60/604/{goods_index:03}", goods_net), ("3/34/343/002", tax)],
                           centre="SERVIS")
            post(Book.INVENTORY, month, 10 + index, f"Výdaj tovaru pre {customer}",
                 [(f"5/50/504/{goods_index:03}", quantity * 80)],
                 [(f"1/13/132/{goods_index:03}", quantity * 80)], invoice, "PREDAJ")
            paid = total if month < months else total * (Decimal("1"), Decimal("0.5"), Decimal("0"))[(index - 1) % 3]
            if paid:
                post(Book.BANK, month, 22, f"Úhrada od {customer}",
                     [(bank, paid)], [(receivable, paid)], invoice, "PREDAJ")
        for index, centre in enumerate(CENTRES, 1):
            payable = f"3/33/331/{index:03}"
            payroll = post(Book.PAYROLL, month, 25, f"Mzdy – {centre}",
                           [(f"5/52/521/{index:03}", 2000), (f"5/52/524/{index:03}", 700)],
                           [(payable, 1500), ("3/33/336/001", 970), ("3/34/342/001", 230)],
                           centre=centre)
            if month < months:
                post(Book.BANK, month, 28, f"Výplata miezd a odvodov – {centre}",
                     [(payable, 1500), ("3/33/336/001", 970), ("3/34/342/001", 230)],
                     [(bank, 2700)], payroll, centre)
        post(Book.DEPRECIATION, month, 28, "Mesačný odpis dielenského zariadenia",
             [("5/55/551/001", 200)], [("0/08/082/001", 200)])

    accounts = chart()
    journals.sort(key=lambda journal: (journal.day, journal.name))
    validate(accounts, journals)
    return accounts, journals


def validate(accounts: list[Account], journals: list[Journal]) -> None:
    paths = {account.path for account in accounts}
    if len(paths) != len(accounts):
        raise ValueError("Duplicate account path")
    parents = {path.rsplit("/", 1)[0] for path in paths if "/" in path}
    if not parents <= paths:
        raise ValueError("Missing account parent")
    if len({journal.name for journal in journals}) != len(journals):
        raise ValueError("Duplicate journal name")
    for journal in journals:
        if len(journal.name) > 10 or len(journal.postings) < 2:
            raise ValueError(f"Invalid journal {journal.name}")
        balance = Decimal(0)
        for posting in journal.postings:
            if posting.account not in paths or posting.account in parents:
                raise ValueError(f"Posting must reference a known leaf: {posting.account}")
            if posting.side not in (Side.DEBIT, Side.CREDIT) or posting.amount <= 0:
                raise ValueError(f"Invalid posting in {journal.name}")
            if posting.amount != posting.amount.quantize(Decimal("0.01")):
                raise ValueError(f"Fractional cent in {journal.name}")
            balance += posting.amount if posting.side is Side.DEBIT else -posting.amount
        if balance:
            raise ValueError(f"Unbalanced journal {journal.name}: {balance}")


def review(accounts: list[Account], journals: list[Journal]) -> dict:
    totals = {account.path: [Decimal(0), Decimal(0)] for account in accounts}
    for journal in journals:
        for posting in journal.postings:
            parts = posting.account.split("/")
            for depth in range(1, len(parts) + 1):
                totals["/".join(parts[:depth])][0 if posting.side is Side.DEBIT else 1] += posting.amount
    return {
        "currency": "EUR",
        "assumptions": [
            "Fictional service/trading company; all amounts and partners are demonstration data.",
            "23% sample VAT on purchases and sales; no VAT settlement or year-end closing.",
            "Payroll uses fixed illustrative deductions, not a statutory payroll calculation.",
            "Final month includes unpaid/part-paid invoices and accrued payroll.",
            "Books are journal categories encoded by prefixes; no separate book entity is created.",
            "Firma is omitted: no database row IDs are assumed. Customer/supplier analytical accounts identify partners.",
        ],
        "import_order": ["Uc_Osnova", "Uctovnictvo"],
        "account_count": len(accounts),
        "journal_count": len(journals),
        "posting_count": sum(len(journal.postings) for journal in journals),
        "books": [{"prefix": book.value[0], "name": book.value[1],
                   "journals": [journal.name for journal in journals if journal.book is book]}
                  for book in Book],
        "accounts": [{"path": account.path, "name": account.name,
                      "parent": account.path.rsplit("/", 1)[0] if "/" in account.path else None,
                      "debit_with_descendants": money(totals[account.path][0]),
                      "credit_with_descendants": money(totals[account.path][1]),
                      "net_debit_with_descendants": money(totals[account.path][0] - totals[account.path][1])}
                     for account in accounts],
        "journals": [{"name": journal.name, "book": journal.book.value[0],
                      "date": journal.day.isoformat(), "document": journal.document,
                      "description": journal.description,
                      "debit": money(sum((p.amount for p in journal.postings if p.side is Side.DEBIT), Decimal(0))),
                      "credit": money(sum((p.amount for p in journal.postings if p.side is Side.CREDIT), Decimal(0)))}
                     for journal in journals],
    }


def write_files(output: Path, accounts: list[Account], journals: list[Journal]) -> None:
    validate(accounts, journals)
    tables = {"Uc_Osnova": [account.row() for account in accounts],
              "Uctovnictvo": [row for journal in journals for row in journal.rows()]}
    names = [f"{table}.{suffix}" for table in tables for suffix in ("json", "csv")] + ["review.json"]
    if any((output / name).exists() for name in names):
        raise ValueError("Output files already exist; choose a new output directory")
    output.mkdir(parents=True, exist_ok=True)
    for table, rows in tables.items():
        (output / f"{table}.json").write_text(
            json.dumps({"table_name": table, "rows": rows}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        with (output / f"{table}.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]["data"]))
            writer.writeheader()
            writer.writerows(row["data"] for row in rows)
    (output / "review.json").write_text(
        json.dumps(review(accounts, journals), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, default=2026)
    parser.add_argument("--months", type=int, default=12)
    parser.add_argument("--output-dir", type=Path, help="Write CSV, staged-import JSON and a review; omit for summary only")
    args = parser.parse_args()
    try:
        accounts, journals = generate(args.year, args.months)
        if args.output_dir:
            write_files(args.output_dir, accounts, journals)
    except ValueError as error:
        parser.error(str(error))
    print(f"{args.year}: {len(accounts)} accounts, {len(journals)} balanced journals, "
          f"{sum(len(j.postings) for j in journals)} postings, {len(Book)} books")
    if args.output_dir:
        print(f"Files written to {args.output_dir}; import Uc_Osnova before Uctovnictvo.")


if __name__ == "__main__":
    main()
