//! Read a supplier invoice or credit note from the original UBL. Reconcile
//! the declared amounts for review without repricing lines or altering values.

use std::collections::{HashMap, HashSet};

use common::iso_money::{
    IsoMoney, can_pad_to_currency, format_decimal, money_from_decimal, money_to_proto,
    optional_money_to_proto, parse_decimal_exact,
};
use common::proto::kompress::einvoicing as api;
use jiff::civil::Date;
use rust_decimal::{Decimal, RoundingStrategy};
use tonic::Status;

use super::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::modules::xml::{self, XmlElement, invalid_document};

#[derive(Clone, Copy)]
struct Node<'a>(&'a XmlElement);

impl<'a> Node<'a> {
    fn children(self, ns: &'static str, name: &'static str) -> impl Iterator<Item = Self> {
        self.0.children.iter().filter_map(move |child| {
            (child.name.namespace.as_deref() == Some(ns) && child.name.local == name)
                .then_some(Self(child))
        })
    }

    fn optional(self, ns: &'static str, name: &'static str) -> Result<Option<Self>, Status> {
        let mut children = self.children(ns, name);
        let first = children.next();
        if children.next().is_some() {
            return Err(invalid_document(format!("duplicate {name}")));
        }
        Ok(first)
    }

    fn one(self, ns: &'static str, name: &'static str) -> Result<Self, Status> {
        self.optional(ns, name)?
            .ok_or_else(|| invalid_document(format!("missing {name}")))
    }

    fn attribute(self, key: &str) -> Result<&'a str, Status> {
        self.0
            .attributes
            .iter()
            .find(|(name, _)| name.namespace.is_none() && name.local == key)
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| invalid_document(format!("missing {}/{key}", self.0.name.local)))
    }

    fn text(self) -> Result<&'a str, Status> {
        let text = self.0.text.trim();
        if self.0.has_element_children() || text.is_empty() {
            return Err(invalid_document(format!(
                "invalid text in {}",
                self.0.name.local
            )));
        }
        Ok(text)
    }

    fn value(self, name: &'static str) -> Result<&'a str, Status> {
        self.one(CBC, name)?.text()
    }

    fn optional_value(self, name: &'static str) -> Result<Option<&'a str>, Status> {
        self.optional(CBC, name)?.map(Node::text).transpose()
    }

    fn decimal(self) -> Result<Decimal, Status> {
        let value = self.text()?;
        if !value
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b'+' | b'-' | b'.'))
        {
            return Err(invalid_document(format!(
                "invalid decimal in {}",
                self.0.name.local
            )));
        }
        parse_decimal_exact(value).map_err(invalid_document)
    }

    fn money(self, currency: &str) -> Result<IsoMoney, Status> {
        if self.attribute("currencyID")? != currency {
            return Err(invalid_document(format!(
                "wrong currency on {}",
                self.0.name.local
            )));
        }
        let amount = self.decimal()?;
        if amount.scale() > 2 {
            return Err(invalid_document(format!(
                "too many decimals in {}",
                self.0.name.local
            )));
        }
        let money = money_from_decimal(amount, currency).map_err(invalid_document)?;
        if !can_pad_to_currency(&money) {
            return Err(invalid_document("amount exceeds currency precision"));
        }
        Ok(money)
    }

    fn amount(self, name: &'static str, currency: &str) -> Result<IsoMoney, Status> {
        self.one(CBC, name)?.money(currency)
    }

    fn optional_amount(
        self,
        name: &'static str,
        currency: &str,
    ) -> Result<Option<IsoMoney>, Status> {
        self.optional(CBC, name)?
            .map(|node| node.money(currency))
            .transpose()
    }
}

// Decimal can reduce scale to fit a sum. Reject that case as well as overflow.
fn add(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, Status> {
    if left.currency() != right.currency() {
        return Err(invalid_document("mixed currencies in invoice totals"));
    }
    let a = left.amount().normalize();
    let b = right.amount().normalize();
    let sum = a
        .checked_add(b)
        .filter(|sum| sum.scale() >= a.scale().max(b.scale()))
        .ok_or_else(|| invalid_document("invoice amounts exceed decimal precision"))?;
    Ok(IsoMoney::from_decimal(sum, left.currency()))
}

fn check(name: &str, declared: IsoMoney, computed: IsoMoney) -> Result<(), Status> {
    if declared != computed {
        return Err(invalid_document(format!("{name} does not reconcile")));
    }
    Ok(())
}

fn date(text: &str) -> Result<Date, Status> {
    text.parse::<Date>()
        .ok()
        .filter(|date| date.to_string() == text)
        .ok_or_else(|| invalid_document("invalid invoice date"))
}

fn due_date(root: Node<'_>) -> Result<String, Status> {
    let mut due = root.optional_value("DueDate")?.map(date).transpose()?;
    for means in root.children(CAC, "PaymentMeans") {
        if let Some(text) = means.optional_value("PaymentDueDate")? {
            let payment_due = date(text)?;
            if due.is_some_and(|existing| existing != payment_due) {
                return Err(invalid_document("conflicting payment due dates"));
            }
            due = Some(payment_due);
        }
    }
    Ok(due.map(|date| date.to_string()).unwrap_or_default())
}

fn party(root: Node<'_>, role: &'static str) -> Result<(String, String), Status> {
    let party = root.one(CAC, role)?.one(CAC, "Party")?;
    let name = party
        .one(CAC, "PartyLegalEntity")?
        .value("RegistrationName")?;
    let endpoint = party.one(CBC, "EndpointID")?;
    let scheme = endpoint.attribute("schemeID")?;
    if scheme.contains(':') || scheme.contains(char::is_whitespace) {
        return Err(invalid_document("invalid participant scheme"));
    }
    Ok((name.into(), format!("{scheme}:{}", endpoint.text()?)))
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Vat<'a> {
    category: &'a str,
    rate: Option<Decimal>,
}

impl<'a> Vat<'a> {
    fn read(node: Node<'a>) -> Result<Self, Status> {
        if node.one(CAC, "TaxScheme")?.value("ID")? != "VAT" {
            return Err(invalid_document("unsupported tax scheme"));
        }
        let category = node.value("ID")?;
        let rate = node
            .optional(CBC, "Percent")?
            .map(Node::decimal)
            .transpose()?;
        let supported = match (category, rate) {
            ("S", Some(rate)) => rate > Decimal::ZERO,
            ("L" | "M", Some(rate)) => rate >= Decimal::ZERO,
            ("AE" | "E" | "G" | "K" | "Z", Some(rate)) => rate.is_zero(),
            ("O", None) => true,
            _ => false,
        };
        if !supported {
            return Err(invalid_document("unsupported VAT category or rate"));
        }
        Ok(Self { category, rate })
    }

    fn rate_text(self) -> String {
        self.rate.as_ref().map(format_decimal).unwrap_or_default()
    }

    // BR-CO-17 applies rounding to the category total. Keep the product and
    // division by 100 exact until that point, even for signed taxable amounts.
    fn expected_tax(self, taxable: IsoMoney) -> Result<IsoMoney, Status> {
        let rate = self.rate.unwrap_or_default().normalize();
        let base = taxable.amount().normalize();
        let product = base
            .mantissa()
            .checked_mul(rate.mantissa())
            .and_then(|value| {
                Decimal::try_from_i128_with_scale(value, base.scale() + rate.scale() + 2).ok()
            })
            .ok_or_else(|| invalid_document("VAT calculation exceeds decimal precision"))?;
        Ok(IsoMoney::from_decimal(
            product.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero),
            taxable.currency(),
        ))
    }

    fn record(self, taxable: &mut HashMap<Self, IsoMoney>, amount: IsoMoney) -> Result<(), Status> {
        if let Some(previous) = taxable.get_mut(&self) {
            *previous = add(*previous, amount)?;
        } else {
            taxable.insert(self, amount);
        }
        Ok(())
    }
}

fn vat_total<'a>(
    root: Node<'a>,
    net: IsoMoney,
    mut taxable: HashMap<Vat<'a>, IsoMoney>,
) -> Result<(IsoMoney, Vec<api::ReceivedVat>), Status> {
    let currency = net.currency().iso_alpha_code;
    let zero = IsoMoney::from_decimal(Decimal::ZERO, net.currency());
    let mut accounting = root.optional_value("TaxCurrencyCode")?;
    let mut document = None;
    for total in root.children(CAC, "TaxTotal") {
        let amount = total.one(CBC, "TaxAmount")?;
        let code = amount.attribute("currencyID")?;
        let tax = amount.money(code)?;
        if code == currency && document.is_none() {
            document = Some((total, tax));
        } else if code != currency
            && accounting == Some(code)
            && total.children(CAC, "TaxSubtotal").next().is_none()
        {
            accounting = None;
        } else {
            return Err(invalid_document("unexpected or duplicate VAT total"));
        }
    }
    if accounting.is_some() {
        return Err(invalid_document(
            "missing VAT total in the accounting currency",
        ));
    }
    let (total, tax) =
        document.ok_or_else(|| invalid_document("missing VAT in document currency"))?;
    let mut breakdown = Vec::new();
    let mut categories = HashSet::new();
    let mut sum_tax = zero;
    let mut sum_net = zero;
    for part in total.children(CAC, "TaxSubtotal") {
        let vat = Vat::read(part.one(CAC, "TaxCategory")?)?;
        if !categories.insert(vat) {
            return Err(invalid_document("duplicate VAT category and rate"));
        }
        let base = part.amount("TaxableAmount", currency)?;
        let amount = part.amount("TaxAmount", currency)?;
        check(
            "VAT taxable amount",
            base,
            taxable.remove(&vat).unwrap_or(zero),
        )?;
        check("VAT category tax", amount, vat.expected_tax(base)?)?;
        sum_net = add(sum_net, base)?;
        sum_tax = add(sum_tax, amount)?;
        breakdown.push(api::ReceivedVat {
            category: vat.category.into(),
            rate: vat.rate_text(),
            taxable: Some(money_to_proto(&base)),
            tax: Some(money_to_proto(&amount)),
        });
    }
    if breakdown.is_empty() || !taxable.is_empty() {
        return Err(invalid_document("missing VAT category in breakdown"));
    }
    check("VAT taxable total", sum_net, net)?;
    check("VAT total", sum_tax, tax)?;
    Ok((tax, breakdown))
}

pub(super) fn parse(xml: &str) -> Result<api::ReceivedInvoice, Status> {
    let document = xml::parse(xml)?;
    let root = Node(&document);
    let (kind, line_name, quantity_name) = match (
        document.name.namespace.as_deref(),
        document.name.local.as_str(),
    ) {
        (Some(INVOICE), "Invoice")
            if root.value("InvoiceTypeCode")? == "380"
                && root.optional(CBC, "CreditNoteTypeCode")?.is_none()
                && root.children(CAC, "CreditNoteLine").next().is_none() =>
        {
            (
                api::ReceivedKind::Invoice,
                "InvoiceLine",
                "InvoicedQuantity",
            )
        }
        (Some(CREDIT_NOTE), "CreditNote")
            if root.value("CreditNoteTypeCode")? == "381"
                && root.optional(CBC, "InvoiceTypeCode")?.is_none()
                && root.children(CAC, "InvoiceLine").next().is_none() =>
        {
            (
                api::ReceivedKind::CreditNote,
                "CreditNoteLine",
                "CreditedQuantity",
            )
        }
        _ => {
            return Err(invalid_document(
                "expected a UBL invoice (380) or credit note (381)",
            ));
        }
    };
    for name in ["CustomizationID", "ProfileID", "UBLVersionID"] {
        root.optional_value(name)?;
    }
    if let Some(issue) = super::presets::peppol_reference_issue(&document) {
        return Err(invalid_document(issue.message));
    }
    let (supplier, supplier_id) = party(root, "AccountingSupplierParty")?;
    let (customer, customer_id) = party(root, "AccountingCustomerParty")?;
    let currency = root.value("DocumentCurrencyCode")?;
    let zero = money_from_decimal(Decimal::ZERO, currency).map_err(invalid_document)?;
    let mut taxable = HashMap::new();
    let mut lines = Vec::new();
    let mut line_ids = HashSet::new();
    let mut line_total = zero;
    for line in root.children(CAC, line_name) {
        let id = line.value("ID")?;
        if !line_ids.insert(id) {
            return Err(invalid_document("duplicate invoice line ID"));
        }
        let quantity = line.one(CBC, quantity_name)?;
        let item = line.one(CAC, "Item")?;
        let name = item.value("Name")?;
        let description = match item.optional_value("Description")? {
            Some(detail) if detail != name => format!("{name}\n{detail}"),
            _ => name.into(),
        };
        let vat = Vat::read(item.one(CAC, "ClassifiedTaxCategory")?)?;
        // Line extension already includes this line's own allowances and charges.
        let amount = line.amount("LineExtensionAmount", currency)?;
        line_total = add(line_total, amount)?;
        vat.record(&mut taxable, amount)?;
        lines.push(api::ReceivedLine {
            id: id.into(),
            description,
            quantity: format_decimal(&quantity.decimal()?),
            unit: quantity.attribute("unitCode")?.into(),
            net: Some(money_to_proto(&amount)),
            vat_rate: vat.rate_text(),
        });
    }
    if lines.is_empty() {
        return Err(invalid_document("missing invoice lines"));
    }

    let mut allowance_sum = zero;
    let mut charge_sum = zero;
    for adjustment in root.children(CAC, "AllowanceCharge") {
        let amount = adjustment.amount("Amount", currency)?;
        let vat = Vat::read(adjustment.one(CAC, "TaxCategory")?)?;
        match adjustment.value("ChargeIndicator")? {
            "true" | "1" => {
                charge_sum = add(charge_sum, amount)?;
                vat.record(&mut taxable, amount)?;
            }
            "false" | "0" => {
                allowance_sum = add(allowance_sum, amount)?;
                vat.record(&mut taxable, -amount)?;
            }
            _ => return Err(invalid_document("invalid ChargeIndicator")),
        }
    }

    let totals = root.one(CAC, "LegalMonetaryTotal")?;
    let allowances = totals.optional_amount("AllowanceTotalAmount", currency)?;
    let charges = totals.optional_amount("ChargeTotalAmount", currency)?;
    let net = totals.amount("TaxExclusiveAmount", currency)?;
    let gross = totals.amount("TaxInclusiveAmount", currency)?;
    let prepaid = totals.optional_amount("PrepaidAmount", currency)?;
    let rounding = totals.optional_amount("PayableRoundingAmount", currency)?;
    let payable = totals.amount("PayableAmount", currency)?;
    check(
        "LineExtensionAmount",
        totals.amount("LineExtensionAmount", currency)?,
        line_total,
    )?;
    check(
        "AllowanceTotalAmount",
        allowances.unwrap_or(zero),
        allowance_sum,
    )?;
    check("ChargeTotalAmount", charges.unwrap_or(zero), charge_sum)?;
    check(
        "TaxExclusiveAmount",
        net,
        add(add(line_total, -allowance_sum)?, charge_sum)?,
    )?;
    let (tax, vat_breakdown) = vat_total(root, net, taxable)?;
    check("TaxInclusiveAmount", gross, add(net, tax)?)?;
    check(
        "PayableAmount",
        payable,
        add(
            add(gross, -prepaid.unwrap_or(zero))?,
            rounding.unwrap_or(zero),
        )?,
    )?;

    let mut prior_invoice_numbers = Vec::new();
    for reference in root.children(CAC, "BillingReference") {
        let previous = reference.one(CAC, "InvoiceDocumentReference")?;
        prior_invoice_numbers.push(previous.value("ID")?.to_owned());
    }
    Ok(api::ReceivedInvoice {
        kind: kind as i32,
        number: root.value("ID")?.into(),
        issue_date: date(root.value("IssueDate")?)?.to_string(),
        due_date: due_date(root)?,
        supplier,
        supplier_id,
        customer,
        customer_id,
        currency: currency.into(),
        net: Some(money_to_proto(&net)),
        tax: Some(money_to_proto(&tax)),
        gross: Some(money_to_proto(&gross)),
        payable: Some(money_to_proto(&payable)),
        lines,
        prepaid: optional_money_to_proto(prepaid.as_ref()),
        rounding: optional_money_to_proto(rounding.as_ref()),
        buyer_reference: root
            .optional_value("BuyerReference")?
            .unwrap_or_default()
            .into(),
        order_reference: root
            .optional(CAC, "OrderReference")?
            .map(|order| order.value("ID"))
            .transpose()?
            .unwrap_or_default()
            .into(),
        prior_invoice_numbers,
        vat_breakdown,
        allowances: optional_money_to_proto(allowances.as_ref()),
        charges: optional_money_to_proto(charges.as_ref()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::tests::database::{EXPECTED, FULL_CREDIT_NOTE, FULL_INVOICE};

    #[test]
    fn reviews_original_references_lines_and_document_currency_totals() {
        let invoice = parse(FULL_INVOICE).unwrap();
        assert_eq!(invoice.kind(), api::ReceivedKind::Invoice);
        assert_eq!(invoice.number, "INV-7");
        assert_eq!(invoice.issue_date, "2027-01-10");
        assert_eq!(invoice.due_date, "2027-02-10");
        assert_eq!(invoice.supplier, "Seller s.r.o.");
        assert_eq!(invoice.supplier_id, "0245:2020123456");
        assert_eq!(invoice.customer_id, "0245:2020654321");
        assert_eq!(invoice.buyer_reference, "REF-1");
        assert_eq!(invoice.order_reference, "PO-1");
        assert_eq!(invoice.prior_invoice_numbers, ["INV-5", "INV-6"]);
        assert_eq!(invoice.lines.len(), 2);
        assert_eq!(invoice.lines[0].description, "Chair\nBlue chairs");
        assert_eq!(invoice.lines[0].quantity, "2");
        assert_eq!(invoice.lines[0].unit, "H87");
        assert_eq!(invoice.lines[0].net.as_ref().unwrap().amount, "100.00");
        assert_eq!(invoice.net.unwrap().amount, "110.00");
        assert_eq!(invoice.allowances.unwrap().amount, "10.00");
        assert_eq!(invoice.charges.unwrap().amount, "10.00");
        let tax = invoice.tax.unwrap();
        assert_eq!(tax.currency, "EUR");
        assert_eq!(tax.amount, "25.30");
        assert_eq!(invoice.vat_breakdown.len(), 2);
        assert_eq!(invoice.vat_breakdown[0].rate, "23");
        assert_eq!(invoice.vat_breakdown[1].category, "E");
        assert_eq!(invoice.gross.unwrap().amount, "135.30");
        assert_eq!(invoice.prepaid.unwrap().amount, "5.00");
        assert_eq!(invoice.rounding.unwrap().amount, "0.70");
        assert_eq!(invoice.payable.unwrap().amount, "131.00");
    }

    #[test]
    fn reads_credit_note_due_date_and_previous_invoice_with_arbitrary_prefixes() {
        let xml = FULL_CREDIT_NOTE
            .replace("cbc:", "basic:")
            .replace("xmlns:cbc=", "xmlns:basic=");
        let credit = parse(&xml).unwrap();
        assert_eq!(credit.kind(), api::ReceivedKind::CreditNote);
        assert_eq!(credit.number, "CN-7");
        assert_eq!(credit.due_date, "2027-02-20");
        assert_eq!(credit.prior_invoice_numbers, ["INV-7"]);
        assert_eq!(credit.lines[0].description, "Returned chair");
        assert_eq!(credit.payable.unwrap().amount, "12.30");
        assert!(credit.rounding.is_none());
        assert!(credit.prepaid.is_none());
    }

    #[test]
    fn refuses_ambiguous_documents_and_unsupported_types() {
        parse(EXPECTED).unwrap();
        for (old, new) in [
            ("Invoice-2", "CreditNote-2"),
            ("CommonBasicComponents-2", "Unrelated-2"),
            ("<cbc:ID>FA", "<cbc:ID>other</cbc:ID><cbc:ID>FA"),
            (
                "<cbc:EndpointID",
                "<cbc:EndpointID schemeID=\"0245\">other</cbc:EndpointID><cbc:EndpointID",
            ),
            ("2027-01-05", "2027-02-30"),
            ("2027-01-19", "2027-01-19T13:00:00"),
            ("<cbc:BuyerReference>PO-77</cbc:BuyerReference>", ""),
            (">380<", ">389<"),
            (">Consulting<", "><cbc:ID>mixed</cbc:ID><"),
            ("<cbc:ID>2</cbc:ID>", "<cbc:ID>1</cbc:ID>"),
            (">10</cbc:InvoicedQuantity>", ">1_0</cbc:InvoicedQuantity>"),
        ] {
            let xml = EXPECTED.replacen(old, new, 1);
            assert_ne!(xml, EXPECTED);
            assert!(parse(&xml).is_err(), "accepted change to {old}");
        }
    }

    #[test]
    fn rejects_currency_mismatches_and_inconsistent_totals() {
        for (old, new) in [
            ("CZK\">632.50", "EUR\">632.50"),
            ("EUR\">25.30", "CZK\">25.30"),
            (
                "EUR\">100.00</cbc:LineExtensionAmount>",
                "USD\">100.00</cbc:LineExtensionAmount>",
            ),
            (
                ">100.00</cbc:LineExtensionAmount>",
                ">99.99</cbc:LineExtensionAmount>",
            ),
            (">110.00</cbc:TaxableAmount>", ">100.00</cbc:TaxableAmount>"),
            (">25.30</cbc:TaxAmount>", ">25.31</cbc:TaxAmount>"),
            (
                ">10.00</cbc:AllowanceTotalAmount>",
                ">9.99</cbc:AllowanceTotalAmount>",
            ),
            (
                ">10.00</cbc:ChargeTotalAmount>",
                ">9.99</cbc:ChargeTotalAmount>",
            ),
            (
                ">110.00</cbc:TaxExclusiveAmount>",
                ">110.01</cbc:TaxExclusiveAmount>",
            ),
            (
                ">135.30</cbc:TaxInclusiveAmount>",
                ">135.31</cbc:TaxInclusiveAmount>",
            ),
            (
                ">0.70</cbc:PayableRoundingAmount>",
                ">0.71</cbc:PayableRoundingAmount>",
            ),
            (
                ">131.00</cbc:PayableAmount>",
                ">131.001</cbc:PayableAmount>",
            ),
            (">5.00</cbc:PrepaidAmount>", ">0</cbc:PrepaidAmount>"),
        ] {
            let xml = FULL_INVOICE.replacen(old, new, 1);
            assert_ne!(xml, FULL_INVOICE);
            assert!(parse(&xml).is_err(), "accepted change to {old}");
        }
    }

    #[test]
    fn requires_vat_breakdown_matching_lines_and_category_rates() {
        let mut missing = EXPECTED.to_owned();
        let start = missing.find("<cac:TaxSubtotal>").unwrap();
        let end = missing.find("</cac:TaxSubtotal>").unwrap() + "</cac:TaxSubtotal>".len();
        missing.replace_range(start..end, "");
        assert!(parse(&missing).is_err());
        let different_rate = EXPECTED.replacen(">23</cbc:Percent>", ">22</cbc:Percent>", 1);
        assert!(parse(&different_rate).is_err());
        let wrong_tax = EXPECTED.replace(">23</cbc:Percent>", ">22</cbc:Percent>");
        assert!(parse(&wrong_tax).is_err());
        let zero_rate = EXPECTED
            .replace(">S</cbc:ID>", ">Z</cbc:ID>")
            .replace(">23</cbc:Percent>", ">0</cbc:Percent>");
        assert!(parse(&zero_rate).is_err());
        let exempt = zero_rate
            .replace(">34.50<", ">0<")
            .replace(">184.50<", ">150<");
        assert_eq!(parse(&exempt).unwrap().tax.unwrap().amount, "0.00");
    }

    #[test]
    fn rejects_amounts_that_only_fit_part_of_the_currency_padding() {
        // This integer fits one more decimal place, but EUR needs two.
        let amount = xml::parse(
            r#"<Amount currencyID="EUR">1000000000000000000000000000</Amount>"#,
        )
        .unwrap();
        assert!(Node(&amount).money("EUR").is_err());
        let amount = xml::parse(r#"<Amount currencyID="EUR">10.5</Amount>"#).unwrap();
        let money = Node(&amount).money("EUR").unwrap();
        assert_eq!(money.amount().scale(), 1);
        assert_eq!(money_to_proto(&money).amount, "10.50");
    }

    #[test]
    fn checks_signed_vat_midpoints_and_rejects_lost_precision() {
        let eur = |amount| money_from_decimal(amount, "EUR").unwrap();
        let vat = Vat {
            category: "S",
            rate: Some(Decimal::new(23, 0)),
        };
        for sign in [1, -1] {
            let base = eur(Decimal::new(sign * 150, 2));
            assert_eq!(
                vat.expected_tax(base).unwrap(),
                eur(Decimal::new(sign * 35, 2))
            );
        }
        let max = eur(Decimal::MAX);
        assert!(add(max, eur(Decimal::new(1, 2))).is_err());
        assert!(add(-max, -max).is_err());
        assert!(vat.expected_tax(max).is_err());
    }
}
