"""Exercise Slovak 384 against both pinned official releases."""

import unittest

import validate
from test_validate import INVOICE, VERSIONS


class SlovakCorrectionTests(unittest.TestCase):
    def test_corrected_invoice_and_slovak_reference_warning(self):
        corrected = (INVOICE.replace(b">380</cbc:InvoiceTypeCode>", b">384</cbc:InvoiceTypeCode>")
                     .replace(b"FA-2027-0001", b"OP-2027-0002")
                     .replace(b"2027-01-05", b"2027-01-07", 1)
                     .replace(b">81101<", b">81102<"))
        reference = (b"<cac:BillingReference><cac:InvoiceDocumentReference>"
                     b"<cbc:ID>FA-2027-0001</cbc:ID><cbc:IssueDate>2027-01-05</cbc:IssueDate>"
                     b"</cac:InvoiceDocumentReference></cac:BillingReference>")
        supplier = b"<cac:AccountingSupplierParty>"
        linked = corrected.replace(supplier, reference + supplier)
        for version in VERSIONS:
            with self.subTest(version=version):
                self.assertEqual(validate.validate(linked, version), [])
                findings = validate.validate(corrected, version)
                self.assertEqual([(issue["rule_id"], issue["severity"]) for issue in findings],
                                 [("SK-R-001", "warning")] if version == "3.1.0" else [])
