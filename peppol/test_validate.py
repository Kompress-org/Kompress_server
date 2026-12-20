"""Exercise the actual pinned XSD and Schematrons against Kompress's UBL fixtures."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import validate


HERE = Path(__file__).resolve().parent
FIXTURES = (HERE.parent / "src/modules/einvoicing/tests.rs").read_text(encoding="utf-8")
VERSIONS = ("3.0.22", "3.1.0")


def fixture(name):
    return re.search(rf'const {name}: &str = r#"(.*?)"#;', FIXTURES, re.DOTALL)[1].encode()


INVOICE = fixture("EXPECTED")
CREDIT = fixture("FULL_CREDIT_NOTE")


class PeppolTests(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("PEPPOL_TEST_MANIFEST"), "requires opt-in HTTPS downloads")
    def test_install_from_publishers(self):
        manifest = os.environ["PEPPOL_TEST_MANIFEST"]
        with tempfile.TemporaryDirectory() as rules:
            subprocess.run([sys.executable, "-I", str(HERE / "prepare.py"),
                            "--manifest", manifest, "--destination", rules], check=True)
            for version in VERSIONS:
                output = subprocess.check_output(
                    [sys.executable, "-I", str(HERE / "validate.py"), version],
                    input=INVOICE, env={**os.environ, "KOMPRESS_PEPPOL_RULES": rules})
                self.assertEqual(json.loads(output), {"version": version, "issues": []})

    def test_both_documents_and_both_releases(self):
        for version in VERSIONS:
            for doc in (INVOICE, CREDIT):
                with self.subTest(version=version, credit=doc == CREDIT):
                    self.assertEqual(validate.validate(doc, version), [])

    def test_xsd_rejects_bad_date_and_wrong_ubl_order(self):
        bad_date = INVOICE.replace(b"2027-01-05", b"2027-19-05")
        late_id = INVOICE.replace(b"<cbc:ID>FA-2027-0001</cbc:ID>", b"").replace(
            b"</cbc:DueDate>", b"</cbc:DueDate><cbc:ID>FA-2027-0001</cbc:ID>")
        for doc in (bad_date, late_id):
            found = validate.validate(doc, VERSIONS[0])
            self.assertEqual((found[0]["layer"], found[0]["severity"]), ("xsd", "error"))

    def test_both_schematrons_run_and_the_order_reference_alternative_works(self):
        ref = b"<cbc:BuyerReference>PO-77</cbc:BuyerReference>"
        no_name = re.sub(b"<cbc:RegistrationName>.*?</cbc:RegistrationName>", b"", INVOICE, count=1)
        for version in VERSIONS:
            errors = validate.validate(no_name.replace(ref, b""), version)
            ids = {(d["layer"], d["rule_id"]) for d in errors if d["severity"] == "error"}
            self.assertIn(("en16931", "BR-06"), ids)
            self.assertIn(("peppol", "PEPPOL-EN16931-R003"), ids)
            order = b"<cac:OrderReference><cbc:ID>PO-77</cbc:ID></cac:OrderReference>"
            self.assertFalse([d for d in validate.validate(INVOICE.replace(ref, order), version)
                              if d["severity"] == "error"])

    def test_slovak_rules_follow_the_selected_release(self):
        incomplete = INVOICE.replace(b"<cbc:PostalZone>81101</cbc:PostalZone>", b"")
        self.assertNotIn("SK-R-004", [d["rule_id"] for d in validate.validate(incomplete, VERSIONS[0])])
        output = subprocess.check_output(
            [sys.executable, "-I", str(HERE / "validate.py"), VERSIONS[1]], input=incomplete)
        result = json.loads(output)
        self.assertEqual(result["version"], VERSIONS[1])
        self.assertIn(("SK-R-004", "warning"), [(d["rule_id"], d["severity"]) for d in result["issues"]])
        self.assertFalse([d for d in result["issues"] if d["severity"] == "error"])

    def test_rounding_examples_still_pass_the_official_rules(self):
        midpoint = (INVOICE.replace(b">30.00<", b">31.50<").replace(b">150.00<", b">151.50<")
                    .replace(b">34.50<", b">34.84<").replace(b">184.50<", b">186.34<"))
        tolerance = INVOICE.replace(b'PriceAmount currencyID="EUR">30.00', b'PriceAmount currencyID="EUR">30.01')
        for doc in (midpoint, tolerance):
            for version in VERSIONS:
                errors = [d for d in validate.validate(doc, version) if d["severity"] == "error"]
                self.assertFalse(errors)

    def test_malformed_xml_dtd_and_excessive_elements(self):
        dtd = b'<!DOCTYPE Invoice [<!ENTITY x SYSTEM "file:///missing">]><Invoice>&x;</Invoice>'
        self.assertEqual(validate.validate(dtd, VERSIONS[1])[0]["rule_id"], "XML-DTD")
        self.assertEqual(validate.validate(b"<Invoice>", VERSIONS[0])[0]["rule_id"], "XML")
        many = b"<Invoice>" + b"<a/>" * validate.MAX_ELEMENTS + b"</Invoice>"
        self.assertEqual(validate.validate(many, VERSIONS[0])[0]["rule_id"], "XML-LIMIT")

    def test_late_errors_always_outrank_truncated_warnings(self):
        warning = validate.issue("en16931", "warning", "W", "/", "Warning")
        error = validate.issue("peppol", "error", "E", "/", "Error")
        with patch.object(validate, "schematron", return_value=[warning] * 123 + [error]):
            result = validate.validate(INVOICE, VERSIONS[0])
        self.assertEqual(len(result), 100)
        self.assertEqual(result[0], error)

    def test_missing_or_changed_assets_and_unknown_version_never_pass(self):
        trusted = validate.Rules().root
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"KOMPRESS_PEPPOL_RULES": tmp}):
            manifest = Path(tmp) / "peppol-rules.json"
            with self.assertRaises(FileNotFoundError):
                validate.validate(INVOICE, VERSIONS[1])
            manifest.write_bytes(b"{}")
            with self.assertRaises(ValueError):
                validate.validate(INVOICE, VERSIONS[1])
            manifest.write_bytes((trusted / manifest.name).read_bytes())
            (Path(tmp) / "UBL-2.1.zip").write_bytes(b"not the official UBL schema")
            with self.assertRaises(ValueError):
                validate.validate(INVOICE, VERSIONS[1])
            with self.assertRaises(ValueError):
                validate.validate(INVOICE, "latest")


if __name__ == "__main__":
    unittest.main()
