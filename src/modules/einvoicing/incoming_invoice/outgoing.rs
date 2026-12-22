//! Cross-field rules that must run on the issued values, regardless of
//! which application populated the tables. Incoming parsing stays separate.
use super::{
    Adjustment, AdjustmentKind, CAC, CBC, Decimal, Invoice, Issue, Kind, Node, Severity, Status,
    VatCategory, date, invalid_document,
};
use crate::i18n;
use jiff::civil::Date;

#[derive(Default)]
struct Findings(Vec<Issue>);

impl Findings {
    fn warning(&mut self, path: &str, message: String) {
        self.0.push(Issue {
            severity: Severity::Warning,
            path: path.into(),
            message,
        });
    }

    fn error(&mut self, path: &str, message: impl Into<String>) {
        self.0.push(Issue {
            severity: Severity::Error,
            path: path.into(),
            message: message.into(),
        });
    }

    fn check(&mut self, path: &str, result: Result<(), Status>) {
        if let Err(error) = result {
            self.error(path, error.message());
        }
    }

    fn identifier(&mut self, path: &str, result: Result<bool, Status>) -> bool {
        result.unwrap_or_else(|error| {
            self.error(path, error.message());
            false
        })
    }
}

fn adjustment(item: &Adjustment, line: bool) -> Result<(), Status> {
    if item.reason.is_empty() && item.reason_code.is_empty() {
        let rule = match (line, item.kind) {
            (true, AdjustmentKind::Allowance) => "BR-42",
            (true, AdjustmentKind::Charge) => "BR-44",
            (false, AdjustmentKind::Allowance) => "BR-33",
            (false, AdjustmentKind::Charge) => "BR-38",
        };
        return Err(invalid_document(format!(
            "{rule} requires a reason or reason code"
        )));
    }
    // OpenPeppol BIS Billing 3.0.22, BR-CL-19 and BR-CL-20. The same
    // XML path uses a different list depending on ChargeIndicator.
    let codes = match item.kind {
        AdjustmentKind::Allowance => include_str!("UNCL5189.txt"),
        AdjustmentKind::Charge => include_str!("UNCL7161.txt"),
    };
    if !item.reason_code.is_empty() && !codes.split_ascii_whitespace().any(|c| c == item.reason_code) {
        return Err(invalid_document(match item.kind {
            AdjustmentKind::Allowance => "BR-CL-19 invalid allowance reason code",
            AdjustmentKind::Charge => "BR-CL-20 invalid charge reason code",
        }));
    }
    Ok(())
}

fn scheme_id(node: Node<'_>) -> Result<Option<&str>, Status> {
    if node.0.attributes.iter().any(|(name, _)| name.namespace.is_none() && name.local == "schemeID") {
        return node.attribute("schemeID").map(Some);
    }
    Ok(None)
}

enum Registration {
    SlovakIco,
    Other,
}

fn registration(party: Node<'_>) -> Result<Option<Registration>, Status> {
    let Some(company) = party.one(CAC, "PartyLegalEntity")?.optional(CBC, "CompanyID")? else {
        return Ok(None);
    };
    let id = company.text()?;
    Ok(Some(if matches!(scheme_id(company)?, None | Some("0158")) && digits(id, 8) {
        Registration::SlovakIco
    } else {
        Registration::Other
    }))
}

fn slovak_party(party: Node<'_>) -> Result<(), Status> {
    let address = party.one(CAC, "PostalAddress")?;
    for field in ["StreetName", "CityName", "PostalZone"] {
        address.value(field)?;
    }
    if let Some(company) = party.one(CAC, "PartyLegalEntity")?.optional(CBC, "CompanyID")?
        && scheme_id(company)? == Some("0158")
        && !digits(company.text()?, 8)
    {
        return Err(invalid_document("Invalid Slovak IČO"));
    }
    for scheme in party.children(CAC, "PartyTaxScheme") {
        let id = scheme.value("CompanyID")?;
        if scheme.one(CAC, "TaxScheme")?.value("ID")? == "VAT"
            && !id.strip_prefix("SK").is_some_and(|number| digits(number, 10))
        {
            return Err(invalid_document(i18n::text("server-invoice-invalid-sk-vat")));
        }
    }
    let endpoint = party.one(CBC, "EndpointID")?;
    let id = endpoint.text()?;
    if endpoint.attribute("schemeID")? != "0245" || !digits(id, 10) {
        return Err(invalid_document(
            "Slovak EndpointID requires scheme 0245 and DIČ",
        ));
    }
    Ok(())
}

fn digits(value: &str, count: usize) -> bool {
    value.len() == count && value.bytes().all(|b| b.is_ascii_digit())
}

// Check these paths before parsing the account so that an absent account
// and a missing ID inside an existing account report the same business rule.
pub(super) fn payments(root: Node<'_>) -> Vec<Issue> {
    let mut issues = Findings::default();
    for (index, payment) in root.children(CAC, "PaymentMeans").enumerate() {
        let (container, message) = match payment.value("PaymentMeansCode") {
            Ok("30" | "58") => ("PayeeFinancialAccount", "BR-61 requires a payment account"),
            Ok("49" | "59") => ("PaymentMandate", "PEPPOL-EN16931-R061 requires a mandate"),
            _ => continue,
        };
        if payment.one(CAC, container).and_then(|n| n.value("ID")).is_err() {
            let path = format!("cac:PaymentMeans[{}]/cac:{container}/cbc:ID", index + 1);
            issues.error(&path, message);
        }
    }
    issues.0
}

fn has_seller_identifier(seller: Node<'_>) -> Result<bool, Status> {
    let mut present = false;
    for party in seller.children(CAC, "PartyIdentification") {
        let id = party.one(CBC, "ID")?;
        id.text()?;
        present |= scheme_id(id)? != Some("SEPA");
    }
    Ok(present)
}

struct TaxContext {
    seller_vat: bool,
    buyer_vat: bool,
    seller_tax: bool,
    buyer_registration: bool,
    seller_sk: bool,
    representative: bool,
}

impl TaxContext {
    fn check(&self, vat: Node<'_>, root: Node<'_>, invoice: &Invoice, path: &str, issues: &mut Findings) -> Result<(), Status> {
        use VatCategory::*;
        let category = VatCategory::parse(vat.value("ID")?)?;
        let reason = vat.optional_value("TaxExemptionReason")?;
        let code = vat.optional_value("TaxExemptionReasonCode")?;
        let has_reason = reason.is_some() || code.is_some();
        let seller_vat = self.seller_vat || self.representative;
        let seller_tax = self.seller_tax || self.representative;
        let mut require = |valid: bool, message: &str| {
            if !valid {
                issues.error(path, message);
            }
        };
        if let Some(expected) = code.and_then(VatCategory::for_reason) {
            require(category == expected, "VATEX code does not match the VAT category");
        }
        match category {
            Standard => {
                if !self.seller_sk {
                    require(seller_tax, "BR-S-02 requires seller tax identification");
                }
                require(!has_reason, "BR-S-10 prohibits VAT exemption reasons");
                if self.seller_sk && !self.seller_vat {
                    issues.error("cac:AccountingSupplierParty/cac:Party/cac:PartyTaxScheme/cbc:CompanyID",
                        i18n::text("server-invoice-seller-sk-vat"));
                }
            }
            Zero => {
                require(seller_tax, "BR-Z-02 requires seller tax identification");
                require(!has_reason, "BR-Z-10 prohibits VAT exemption reasons");
            }
            Igic => {
                require(seller_tax, "BR-AF-02 requires seller tax identification for IGIC");
                require(!has_reason, "BR-AF-10 prohibits IGIC exemption reasons");
            }
            Ipsi => {
                require(seller_tax, "BR-AG-02 requires seller tax identification for IPSI");
                require(!has_reason, "BR-AG-10 prohibits IPSI exemption reasons");
            }
            Exempt => {
                require(seller_tax, "BR-E-02 requires seller tax identification");
                require(has_reason, "BR-E-10 requires an exemption reason or code");
            }
            ReverseCharge => {
                require(seller_tax, "BR-AE-02 requires seller tax identification");
                require(self.buyer_vat || self.buyer_registration, "BR-AE-02 requires buyer VAT or registration ID");
                require(has_reason && code.is_none_or(|v| v.eq_ignore_ascii_case("VATEX-EU-AE")),
                    "BR-AE-10 requires a reverse charge reason");
                if self.seller_sk {
                    require(reason.is_some_and(|text| text.to_lowercase().contains("prenesenie daňovej povinnosti")),
                        "Missing Slovak reverse charge wording");
                }
            }
            OutsideScope => {
                require(invoice.vat_breakdown.len() == 1 && !seller_vat && !self.buyer_vat,
                    "BR-O-02 / BR-O-11 require O alone, without VAT IDs");
                require(has_reason && code.is_none_or(|v| v.eq_ignore_ascii_case("VATEX-EU-O")),
                    "BR-O-10 requires a not subject to VAT reason");
            }
            IntraCommunity => {
                require(seller_vat && self.buyer_vat, "BR-IC-02 requires seller and buyer VAT identification");
                require(has_reason && code.is_none_or(|v| v.eq_ignore_ascii_case("VATEX-EU-IC")),
                    "BR-IC-10 requires an intra-community supply reason or code");
                let delivery = root.optional(CAC, "Delivery")?;
                let supplied = delivery.map(|n| n.optional_value("ActualDeliveryDate")).transpose()?.flatten();
                let period = root.optional(CAC, "InvoicePeriod")?;
                require(supplied.is_some() || period.is_some_and(|p| p.0.has_element_children()),
                    "BR-IC-11 requires delivery date or invoice period");
                require(invoice.delivery_address.as_ref().is_some_and(|a| !a.country.is_empty()),
                    "BR-IC-12 requires delivery country");
            }
            Export => {
                require(seller_vat, "BR-G-02 requires seller VAT identification");
                require(has_reason && code.is_none_or(|v| v.eq_ignore_ascii_case("VATEX-EU-G")),
                    "BR-G-10 requires an export reason or code");
            }
        }
        Ok(())
    }
}

fn tax_point(root: Node<'_>, issue_date: Date, seller_sk: bool, issues: &mut Findings) {
    let path = "cbc:TaxPointDate";
    let Ok(point) = root.optional_value("TaxPointDate").and_then(|v| v.map(date).transpose()) else {
        issues.error(path, i18n::text("server-invoice-invalid-tax-date"));
        return;
    };
    let coded = root.has_tax_point_code();
    if point.is_some() && coded {
        issues.error("cac:InvoicePeriod/cbc:DescriptionCode", i18n::text("server-invoice-tax-date-code"));
    }
    if !seller_sk {
        return;
    }
    let Some(delivery) = root.children(CAC, "Delivery").next() else { return };
    match delivery.optional_value("ActualDeliveryDate").and_then(|v| v.map(date).transpose()) {
        Err(_) => issues.error("cac:Delivery/cbc:ActualDeliveryDate", i18n::text("server-invoice-invalid-delivery")),
        Ok(Some(day)) if day != issue_date && point != Some(day) => {
            issues.error(path, i18n::text(if coded && point.is_none() {
                "server-invoice-replace-tax-code"
            } else {
                "server-invoice-tax-date"
            }));
        }
        _ => {}
    }
}

fn taxes(root: Node<'_>, invoice: &Invoice, sending_on: Option<Date>, issues: &mut Findings) -> Result<(), Status> {
    let seller = root.one(CAC, "AccountingSupplierParty")?.one(CAC, "Party")?;
    let buyer = root.one(CAC, "AccountingCustomerParty")?.one(CAC, "Party")?;
    let seller_path = "cac:AccountingSupplierParty/cac:Party";
    let buyer_path = "cac:AccountingCustomerParty/cac:Party";
    let seller_sk = invoice.supplier_details.address.as_ref().is_some_and(|a| a.country == "SK");
    let buyer_sk = invoice.customer_details.address.as_ref().is_some_and(|a| a.country == "SK");
    let issue_date = date(&invoice.issue_date)?;
    tax_point(root, issue_date, seller_sk, issues);
    if seller_sk {
        issues.check(seller_path, slovak_party(seller));
        if matches!(invoice.kind, Kind::CreditNote) && invoice.prior_invoice_numbers.is_empty() {
            issues.error("cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID",
                i18n::text("server-invoice-original-number"));
        }
        if sending_on.is_some_and(|today| today != issue_date) {
            issues.warning("cbc:IssueDate", i18n::text("server-invoice-send-date"));
        }
        if invoice.net.0.currency().iso_alpha_code != "EUR"
            && root.optional_value("TaxCurrencyCode")? != Some("EUR")
        {
            issues.error("cbc:TaxCurrencyCode", "Slovak VAT requires a separate EUR tax total");
        }
    }
    if buyer_sk {
        issues.check(buyer_path, slovak_party(buyer));
    }
    let seller_vat = !invoice.supplier_details.vat_ids.is_empty();
    let seller_id = issues.identifier(seller_path, has_seller_identifier(seller));
    let seller_registered = issues.identifier(seller_path, registration(seller).map(|id| id.is_some()));
    if !seller_vat && !seller_registered && !seller_id {
        issues.error(seller_path, "BR-CO-26 requires a seller identifier");
    }
    let buyer_registration = registration(buyer);
    let buyer_vat = !invoice.customer_details.vat_ids.is_empty();
    if buyer_sk && !buyer_vat && matches!(buyer_registration, Ok(None | Some(Registration::Other))) {
        issues.warning(buyer_path, i18n::text("server-invoice-buyer-id"));
    }
    let parties = TaxContext {
        seller_vat,
        seller_sk,
        buyer_vat,
        buyer_registration: issues.identifier(buyer_path, buyer_registration.map(|id| id.is_some())),
        representative: invoice.representative_details.as_ref().is_some_and(|party| !party.vat_ids.is_empty()),
        seller_tax: seller.children(CAC, "PartyTaxScheme").any(|scheme| scheme.value("CompanyID").is_ok()),
    };
    for (i, total) in root.children(CAC, "TaxTotal").enumerate() {
        let path = format!("cac:TaxTotal[{}]", i + 1);
        let amount = total.one(CBC, "TaxAmount")?.decimal()?;
        let tax = *invoice.tax.0.amount();
        if (amount < Decimal::ZERO && tax > Decimal::ZERO) || (amount > Decimal::ZERO && tax < Decimal::ZERO) {
            issues.error(&format!("{path}/cbc:TaxAmount"), "PEPPOL-EN16931-R055 requires matching VAT signs");
        }
        for (j, part) in total.children(CAC, "TaxSubtotal").enumerate() {
            let group = format!("{path}/cac:TaxSubtotal[{}]/cac:TaxCategory", j + 1);
            let result = parties.check(part.one(CAC, "TaxCategory")?, root, invoice, &group, issues);
            issues.check(&group, result);
        }
    }
    Ok(())
}

pub(super) fn validate(root: Node<'_>, invoice: &Invoice, sending_on: Option<Date>) -> Vec<Issue> {
    let mut issues = Findings::default();
    let line_name = match invoice.kind {
        Kind::CreditNote => "CreditNoteLine",
        Kind::Invoice | Kind::Correction => {
            if *invoice.payable.0.amount() > Decimal::ZERO && root.value("DueDate").is_err()
                && root.one(CAC, "PaymentTerms").and_then(|terms| terms.value("Note")).is_err()
            {
                issues.warning("cbc:DueDate", i18n::text("server-invoice-payment-terms"));
            }
            "InvoiceLine"
        }
    };
    for (i, item) in invoice.adjustments.iter().enumerate() {
        issues.check(&format!("cac:AllowanceCharge[{}]", i + 1), adjustment(item, false));
    }
    for (i, line) in invoice.lines.iter().enumerate() {
        for (j, item) in line.pricing.adjustments.iter().enumerate() {
            issues.check(&format!("cac:{line_name}[{}]/cac:AllowanceCharge[{}]", i + 1, j + 1),
                adjustment(item, true));
        }
    }
    let result = taxes(root, invoice, sending_on, &mut issues);
    issues.check("cac:TaxTotal", result);
    issues.0
}

#[cfg(test)]
mod tests;
