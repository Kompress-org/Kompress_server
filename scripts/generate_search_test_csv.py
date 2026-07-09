#!/usr/bin/env python3
import argparse
import csv
import json
import random
from pathlib import Path


PROFILE = "search_test_2026"
TABLE = "test_me"
COLUMNS = [
    "firma",
    "kz",
    "drc",
    "vztah",
    "ulica",
    "psc",
    "mesto",
    "stat",
    "banka",
    "ucet",
    "skladmesto",
    "ico",
    "kontakt",
    "tel",
    "skladulica",
    "fax",
]

CITIES = [
    "Bratislava",
    "Kosice",
    "Presov",
    "Nitra",
    "Trnava",
    "Zilina",
    "Banska Bystrica",
    "Trencin",
    "Martin",
    "Poprad",
    "Komarno",
    "Lucenec",
]
STATES = ["SK", "CZ", "AT", "DE", "PL", "HU"]
BANKS = ["Tatra banka", "VUB", "Slovenska sporitelna", "CSOB", "Prima banka", "UniCredit"]
RELATIONS = ["zakaznik", "dodavatel", "partner", "blokovany", "vip", "archiv"]
STREETS = ["Hlavna", "Dlha", "Mlynska", "Namestie SNP", "Tovarenska", "Jarna", "Letna"]
PEOPLE = [
    "Jan Novak",
    "Eva Kralova",
    "Peter Horvath",
    "Lucia Mrazova",
    "Marek Urban",
    "Anna Vesela",
]
COMPANY_WORDS = [
    "Atlas",
    "Beta",
    "Delta",
    "Orion",
    "Vertex",
    "Nova",
    "Kappa",
    "Omega",
    "Sigma",
    "Apex",
]

SPECIAL_ROWS = [
    {
        "firma": "SEARCH_EXACT_ALPHA",
        "kz": "KZ-EXACT-001",
        "drc": "DRC-ALPHA-0001",
        "vztah": "vip",
        "ulica": "Exact Street 1",
        "psc": "81101",
        "mesto": "Bratislava",
        "stat": "SK",
        "banka": "Tatra banka",
        "ucet": "SK11 1111 1111 1111 1111 1111",
        "skladmesto": "Warehouse Exact",
        "ico": "12345678",
        "kontakt": "Exact Alpha Contact",
        "tel": "+421900000001",
        "skladulica": "Depot Exact 1",
        "fax": "FAX-EXACT-001",
    },
    {
        "firma": "PREFIX_ONLY_BETA Logistics",
        "kz": "KZ-PREFIX-002",
        "drc": "DRC-BETA-0002",
        "vztah": "dodavatel",
        "ulica": "Prefix Street 2",
        "psc": "04001",
        "mesto": "Kosice",
        "stat": "SK",
        "banka": "VUB",
        "ucet": "SK22 2222 2222 2222 2222 2222",
        "skladmesto": "Prefix Hub",
        "ico": "22345678",
        "kontakt": "Beta Prefix",
        "tel": "+421900000002",
        "skladulica": "Depot Prefix 2",
        "fax": "FAX-PREFIX-002",
    },
    {
        "firma": "Global Trading SUFFIX_ONLY_GAMMA",
        "kz": "KZ-SUFFIX-003",
        "drc": "DRC-GAMMA-0003",
        "vztah": "partner",
        "ulica": "Suffix Street 3",
        "psc": "08001",
        "mesto": "Presov",
        "stat": "SK",
        "banka": "CSOB",
        "ucet": "SK33 3333 3333 3333 3333 3333",
        "skladmesto": "Suffix Yard",
        "ico": "32345678",
        "kontakt": "Gamma Suffix",
        "tel": "+421900000003",
        "skladulica": "Depot Suffix 3",
        "fax": "FAX-SUFFIX-003",
    },
    {
        "firma": "Contains needle_midpoint Services",
        "kz": "KZ-CONTAINS-004",
        "drc": "DRC-CONTAINS-0004",
        "vztah": "zakaznik",
        "ulica": "Contains Street 4",
        "psc": "94901",
        "mesto": "Nitra",
        "stat": "SK",
        "banka": "Prima banka",
        "ucet": "SK44 4444 4444 4444 4444 4444",
        "skladmesto": "Needle Warehouse",
        "ico": "42345678",
        "kontakt": "Contains Person",
        "tel": "+421900000004",
        "skladulica": "Depot Contains 4",
        "fax": "FAX-CONTAINS-004",
    },
    {
        "firma": "CaseMiXeD Search Ltd",
        "kz": "case-token",
        "drc": "DRC-CASE-0005",
        "vztah": "VIP",
        "ulica": "Case Street 5",
        "psc": "91701",
        "mesto": "Trnava",
        "stat": "SK",
        "banka": "UniCredit",
        "ucet": "SK55 5555 5555 5555 5555 5555",
        "skladmesto": "Mixed Case Warehouse",
        "ico": "52345678",
        "kontakt": "CASE Contact",
        "tel": "+421900000005",
        "skladulica": "Depot Case 5",
        "fax": "FAX-CASE-005",
    },
    {
        "firma": "Quoted, Comma and \"Double Quote\" s.r.o.",
        "kz": "KZ-PUNCT-006",
        "drc": "DRC-PUNCT-0006",
        "vztah": "partner",
        "ulica": "Comma, Quote \"Street\" 6",
        "psc": "01001",
        "mesto": "Zilina",
        "stat": "SK",
        "banka": "Slovenska sporitelna",
        "ucet": "SK66 6666 6666 6666 6666 6666",
        "skladmesto": "Punctuation Hub",
        "ico": "62345678",
        "kontakt": "Quote Tester",
        "tel": "+421900000006",
        "skladulica": "Depot, Quote 6",
        "fax": "FAX-PUNCT-006",
    },
    {
        "firma": "Multiline Address Test",
        "kz": "KZ-MULTILINE-007",
        "drc": "DRC-MULTILINE-0007",
        "vztah": "zakaznik",
        "ulica": "First line\nSecond line",
        "psc": "05801",
        "mesto": "Poprad",
        "stat": "SK",
        "banka": "Tatra banka",
        "ucet": "SK77 7777 7777 7777 7777 7777",
        "skladmesto": "Multiline Warehouse",
        "ico": "72345678",
        "kontakt": "Line Break",
        "tel": "+421900000007",
        "skladulica": "Depot Multiline 7",
        "fax": "FAX-MULTILINE-007",
    },
    {
        "firma": "Empty Optional Fields",
        "kz": "",
        "drc": "",
        "vztah": "archiv",
        "ulica": "",
        "psc": "",
        "mesto": "Martin",
        "stat": "SK",
        "banka": "",
        "ucet": "",
        "skladmesto": "",
        "ico": "82345678",
        "kontakt": "",
        "tel": "",
        "skladulica": "",
        "fax": "",
    },
    {
        "firma": "Ascii Cafe and Unicode Cafe",
        "kz": "KZ-UNICODE-008",
        "drc": "DRC-UNICODE-0008",
        "vztah": "zakaznik",
        "ulica": "Unicode Street 8",
        "psc": "94501",
        "mesto": "Komarno",
        "stat": "SK",
        "banka": "VUB",
        "ucet": "SK88 8888 8888 8888 8888 8888",
        "skladmesto": "Cafe Warehouse",
        "ico": "92345678",
        "kontakt": "Cafe Tester \u017dilina",
        "tel": "+421900000008",
        "skladulica": "Depot Unicode 8",
        "fax": "FAX-UNICODE-008",
    },
]


def generated_row(index: int, rng: random.Random) -> dict[str, str]:
    city = CITIES[index % len(CITIES)]
    state = STATES[index % len(STATES)]
    bank = BANKS[index % len(BANKS)]
    relation = RELATIONS[index % len(RELATIONS)]
    street = STREETS[index % len(STREETS)]
    word_a = COMPANY_WORDS[index % len(COMPANY_WORDS)]
    word_b = COMPANY_WORDS[(index * 7) % len(COMPANY_WORDS)]
    psc = f"{80000 + (index % 19999):05d}"
    ico = f"{10000000 + index:08d}"
    account = f"SK{index % 90 + 10:02d} {rng.randrange(10**4):04d} {rng.randrange(10**4):04d} {rng.randrange(10**4):04d} {rng.randrange(10**4):04d} {rng.randrange(10**4):04d}"
    return {
        "firma": f"{word_a} {word_b} SearchCo {index:05d}",
        "kz": f"KZ-{index % 250:03d}",
        "drc": f"DRC-{state}-{index:06d}",
        "vztah": relation,
        "ulica": f"{street} {index % 300 + 1}",
        "psc": psc,
        "mesto": city,
        "stat": state,
        "banka": bank,
        "ucet": account,
        "skladmesto": f"{city} sklad {index % 40:02d}",
        "ico": ico,
        "kontakt": PEOPLE[index % len(PEOPLE)],
        "tel": f"+4219{index % 100000000:08d}",
        "skladulica": f"Skladova {index % 500 + 1}",
        "fax": f"FAX-{index % 1000:03d}",
    }


def write_csv(path: Path, rows: int, seed: int) -> None:
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow([PROFILE])
        writer.writerow([TABLE] * len(COLUMNS))
        writer.writerow(COLUMNS)

        written = 0
        for row in SPECIAL_ROWS:
            if written >= rows:
                return
            writer.writerow([row[column] for column in COLUMNS])
            written += 1

        while written < rows:
            row = generated_row(written, rng)
            writer.writerow([row[column] for column in COLUMNS])
            written += 1


def write_search_plan(path: Path, rows: int) -> None:
    plan = {
        "csv_rows": rows,
        "profile": PROFILE,
        "table": TABLE,
        "columns": COLUMNS,
        "manual_search_cases": [
            {"kind": "text", "query": "SEARCH_EXACT_ALPHA", "expect": "single exact sentinel row"},
            {"kind": "text", "query": "needle_midpoint", "expect": "contains sentinel row"},
            {"kind": "text", "query": "casemixed", "expect": "case-insensitive match if implemented"},
            {"kind": "text", "query": "Quote", "expect": "quoted/comma punctuation row"},
            {"kind": "text", "query": "Second line", "expect": "multiline CSV field row"},
            {"kind": "column_equals", "column": "vztah", "value": "vip", "expect": "vip rows"},
            {"kind": "column_contains", "column": "firma", "value": "SearchCo", "expect": "generated bulk rows"},
            {"kind": "column_starts_with", "column": "firma", "value": "PREFIX_ONLY_BETA", "expect": "prefix sentinel row"},
            {"kind": "column_ends_with", "column": "firma", "value": "SUFFIX_ONLY_GAMMA", "expect": "suffix sentinel row"},
            {"kind": "column_equals", "column": "ico", "value": "12345678", "expect": "exact numeric-looking text row"},
            {"kind": "column_contains", "column": "tel", "value": "+42190000000", "expect": "phone sentinel rows"},
            {"kind": "column_is_null_or_blank", "column": "kz", "expect": "empty optional fields row imports as null"},
            {"kind": "sort", "column": "firma", "expect": "stable alphabetic ordering"},
            {"kind": "sort", "column": "ico", "expect": "lexicographic text ordering"},
        ],
    }
    path.write_text(json.dumps(plan, indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("/tmp/search_test_2026_test_me_import.csv"),
    )
    parser.add_argument("--seed", type=int, default=20260709)
    args = parser.parse_args()

    if args.rows < 1:
        raise SystemExit("--rows must be at least 1")

    write_csv(args.output, args.rows, args.seed)
    plan_path = args.output.with_suffix(".search-plan.json")
    write_search_plan(plan_path, args.rows)
    print(f"Wrote {args.rows} rows to {args.output}")
    print(f"Wrote search plan to {plan_path}")


if __name__ == "__main__":
    main()
