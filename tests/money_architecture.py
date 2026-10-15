"""Artifact-free guards against known monetary boundary bypasses.

Run directly with python3; these guards supplement Rust arithmetic/integration
coverage and do not establish runtime correctness on their own.
"""
from pathlib import Path
import re
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "src"


def production_sources():
    for path in SOURCE.rglob("*.rs"):
        if "test" in path.name:
            continue
        yield path.relative_to(SOURCE).as_posix(), path.read_text().split("#[cfg(test)]", 1)[0]


class MoneyArchitecture(unittest.TestCase):
    def reject_pattern(self, pattern, exemptions=()):
        for name, source in production_sources():
            if name in exemptions:
                continue
            with self.subTest(path=name):
                self.assertIsNone(re.search(pattern, source), f"Monetary boundary bypass in {name}")

    def test_native_money_is_owned_by_the_central_wrapper(self):
        self.reject_pattern(r"rusty_money::(?:Money|ExchangeRate|Exchange)\b", ("column_types/money.rs",))
        self.reject_pattern(r"use rusty_money::\{[^}]*\b(?:Money|ExchangeRate|Exchange)\b", ("column_types/money.rs",))

    def test_wrapper_cannot_delegate_financial_arithmetic_to_decimal(self):
        source = (SOURCE / "column_types/money.rs").read_text().split("#[cfg(test)]", 1)[0]
        self.assertIsNone(re.search(r"self\.0\.(?:add|sub|mul|div|exchange_to)\(", source))

    def test_numeric_storage_does_not_decode_directly_as_decimal(self):
        self.reject_pattern(r"try_get\s*::\s*<\s*(?:Option<)?(?:rust_decimal::)?Decimal\b")
        self.reject_pattern(r":\s*(?:Option<)?Decimal>?\s*=\s*\w+\.try_get")

    def test_decimal_value_boundaries_use_the_exact_parser(self):
        # Script validation only infers a literal's type; it does not construct money.
        self.reject_pattern(r"parse\s*::\s*<\s*(?:rust_decimal::)?Decimal\s*>", ("table_script/validation.rs",))

    def test_currency_lookup_uses_the_shared_validator(self):
        self.reject_pattern(r"(?:rusty_money::)?iso::find\(")

    def test_rescaling_is_confined_to_the_strict_numeric_decoder(self):
        self.reject_pattern(r"\.rescale\(", ("column_types/stored_decimal.rs",))


if __name__ == "__main__":
    unittest.main()
