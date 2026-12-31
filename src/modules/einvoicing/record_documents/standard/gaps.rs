//! What a finished document has. A gap never stops the print. It stays blank
//! on the page and is named in one warning above the PDF.

use super::*;

/// The wording of a gap, and whether the document has it.
type Gap = (&'static str, bool);

/// The type code of an ordinary invoice, the only one a proforma may carry.
const COMMERCIAL_INVOICE: &str = "380";

fn dated(text: &str) -> bool {
    text.parse::<Date>().is_ok()
}

impl Writer<'_> {
    pub(super) fn warning(&self) -> Option<String> {
        let mut gaps = match self.document {
            StandardDocument::DeliveryNote => self.delivery_note_gaps(),
            StandardDocument::Proforma => self.proforma_gaps(),
            _ => self.invoice_gaps(),
        };
        gaps.extend(self.line_gaps());
        let names = gaps
            .into_iter()
            .filter(|(_, missing)| *missing)
            .map(|(key, _)| self.label(&format!("missing-{key}")));
        let missing = self.labelled("missing", joined(names, ", "));
        let code = type_code(self.root);
        let other = self.document == StandardDocument::Proforma
            && !code.is_empty()
            && code != COMMERCIAL_INVOICE;
        let other = if other {
            self.label("proforma-type")
        } else {
            String::new()
        };
        Some(joined([missing, other], ". ")).filter(|warning| !warning.is_empty())
    }

    fn total(&self, name: &'static str) -> Option<IsoMoney> {
        money(part(self.root, &["LegalMonetaryTotal"]), name)
    }

    fn invoice_gaps(&self) -> Vec<Gap> {
        let (seller, buyer) = (self.party(SELLER), self.party(BUYER));
        let taxed = !self.untaxed;
        // Money goes back with a credit note, so it has no due date and no account.
        let credit = self.kind == Kind::CreditNote;
        let categories: Vec<_> = self
            .subtotals()
            .map(|subtotal| part(Some(subtotal), &["TaxCategory"]))
            .collect();
        let buyer_taxed = categories
            .iter()
            .any(|category| matches!(Vat::of(*category), Vat::ReverseCharge | Vat::Union));
        let unexplained = categories.iter().any(|category| {
            Vat::of(*category) == Vat::Exempt
                && text(*category, "TaxExemptionReason").is_empty()
                && text(*category, "TaxExemptionReasonCode").is_empty()
        });
        let corrects = matches!(self.kind, Kind::CreditNote | Kind::Correction);
        let unpaid = self
            .total("PayableAmount")
            .is_some_and(|total| total.is_positive());
        let transfer = self.payments().contains(&Payment::Transfer);
        let supplied = if self.paid_ahead() {
            "paid"
        } else {
            "delivered"
        };
        vec![
            ("invoice-number", text(self.root, "ID").is_empty()),
            ("seller-name", name(seller).is_empty()),
            ("buyer-name", name(buyer).is_empty()),
            ("issued", !dated(&self.issued())),
            ("due", !credit && !dated(&self.due_date())),
            ("base", taxed && self.total("TaxExclusiveAmount").is_none()),
            (
                "tax",
                taxed && money(self.tax_total(), "TaxAmount").is_none(),
            ),
            ("payable", self.total("PayableAmount").is_none()),
            ("lines", self.lines().next().is_none()),
            ("recap", taxed && categories.is_empty()),
            ("seller-address", self.address(SELLER).unfinished()),
            ("buyer-address", self.address(BUYER).unfinished()),
            ("seller-vat", taxed && vat_id(seller).is_empty()),
            (supplied, !dated(&self.tax_point())),
            ("buyer-vat", buyer_taxed && vat_id(buyer).is_empty()),
            ("exemption", unexplained),
            (
                "euros",
                taxed && self.foreign_currency().is_some() && self.tax_in_euros().is_none(),
            ),
            ("original", corrects && self.originals().is_empty()),
            (
                "iban",
                !credit && transfer && unpaid && self.accounts().is_empty(),
            ),
        ]
    }

    fn proforma_gaps(&self) -> Vec<Gap> {
        let other_payment = self
            .payments()
            .iter()
            .any(|payment| *payment != Payment::Transfer);
        vec![
            ("proforma-number", text(self.root, "ID").is_empty()),
            ("seller-name", name(self.party(SELLER)).is_empty()),
            ("buyer-name", name(self.party(BUYER)).is_empty()),
            ("issued", !dated(&self.issued())),
            ("due", !dated(&self.due_date())),
            ("payable", self.total("PayableAmount").is_none()),
            ("goods", self.lines().next().is_none()),
            ("seller-address", self.address(SELLER).unfinished()),
            ("buyer-address", self.address(BUYER).unfinished()),
            ("iban", !other_payment && self.accounts().is_empty()),
            ("reference", self.payment_reference().is_empty()),
        ]
    }

    fn delivery_note_gaps(&self) -> Vec<Gap> {
        let nowhere = self.destination().unfinished() && self.address(BUYER).unfinished();
        vec![
            ("delivery-note-number", self.number().is_empty()),
            ("supplier-name", name(self.party(SELLER)).is_empty()),
            ("customer-name", name(self.party(BUYER)).is_empty()),
            ("delivered", !dated(&delivered(self.root))),
            ("goods", self.lines().next().is_none()),
            ("supplier-address", self.address(SELLER).unfinished()),
            ("delivery-address", nowhere),
        ]
    }

    fn line_gaps(&self) -> Vec<Gap> {
        let any = |missing: &dyn Fn(Option<Node<'_>>) -> bool| {
            self.lines().any(|line| missing(Some(line)))
        };
        let mut gaps = vec![
            (
                "item-name",
                any(&|line| text(part(line, &["Item"]), "Name").is_empty()),
            ),
            ("quantity", any(&|line| quantity(line).is_none())),
        ];
        if self.priced() {
            gaps.push((
                "price",
                any(&|line| money(part(line, &["Price"]), "PriceAmount").is_none()),
            ));
        }
        if self.document == StandardDocument::Invoice && !self.untaxed {
            gaps.push((
                "rate",
                any(&|line| {
                    let category = part(line, &["Item", "ClassifiedTaxCategory"]);
                    Vat::of(category) != Vat::Outside && decimal(category, "Percent").is_none()
                }),
            ));
        }
        gaps
    }
}
