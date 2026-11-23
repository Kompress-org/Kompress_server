"""Artifact-free checks enforcing explicit `schema_id` tenant scoping on shared accounting tables."""

from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src"

QUERY_CALL = re.compile(r"\bsqlx::query(?:_as|_scalar)?!?\s*\(")
JOURNAL_TABLE = re.compile(
    r"\b(?:FROM|JOIN|INTO|UPDATE|DELETE\s+FROM)\s+(?:public\.)?(journal_books|journal_lines)\b",
    re.IGNORECASE,
)
SCHEMA_ID = re.compile(r"\bschema_id\b", re.IGNORECASE)
CFG_TEST = re.compile(r"(?m)^\s*#\[\s*cfg\s*\(\s*test\s*\)\s*\]")


def strip_cfg_test_tail(text: str) -> str:
    """Drop trailing inline `#[cfg(test)] mod tests { ... }` blocks from production scans."""
    match = CFG_TEST.search(text)
    if match is None:
        return text
    return text[: match.start()]


def extract_balanced_call(text: str, open_paren: int) -> str:
    """Return the full argument list of a `sqlx::query*(...)` call, respecting strings/comments."""
    depth = 0
    i = open_paren
    n = len(text)
    in_string = False
    raw_hashes = None
    while i < n:
        ch = text[i]
        if raw_hashes is not None:
            if ch == '"' and text[i + 1 : i + 1 + raw_hashes] == "#" * raw_hashes:
                i += 1 + raw_hashes
                raw_hashes = None
                continue
            i += 1
            continue
        if in_string:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            nl = text.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "r" and i + 1 < n and text[i + 1] in ('"', "#"):
            j = i + 1
            while j < n and text[j] == "#":
                j += 1
            if j < n and text[j] == '"':
                raw_hashes = j - (i + 1)
                i = j + 1
                continue
        if ch == '"':
            in_string = True
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren : i + 1]
        i += 1
    return text[open_paren:]


class AccountingTenantIsolation(unittest.TestCase):
    def test_journal_table_queries_scope_by_schema_id(self):
        checked = 0
        violations = []
        for path in sorted(SOURCE.rglob("*.rs")):
            relative = path.relative_to(SOURCE).as_posix()
            if "test" in path.name or "/tests/" in f"/{relative}":
                continue
            text = strip_cfg_test_tail(path.read_text())
            for match in QUERY_CALL.finditer(text):
                call = extract_balanced_call(text, match.end() - 1)
                if not JOURNAL_TABLE.search(call):
                    continue
                if "pg_get_serial_sequence" in call:
                    continue
                checked += 1
                if not SCHEMA_ID.search(call):
                    line = text[: match.start()].count("\n") + 1
                    violations.append(f"{relative}:{line}")

        self.assertGreaterEqual(
            checked,
            40,
            f"Expected to inspect at least 40 journal_books/journal_lines queries, found {checked}",
        )
        self.assertEqual(
            violations,
            [],
            "Every query touching shared multi-tenant `journal_books` or `journal_lines` "
            f"must explicitly filter/bind `schema_id`: {violations}",
        )


if __name__ == "__main__":
    unittest.main()
