//! Cross-field rules that must run on the issued values, regardless of
//! which application populated the tables. Incoming parsing stays separate.
use super::super::format::Place;
use super::{CAC, CBC, CREDIT_NOTE, INVOICE, Issue, Node, Severity, VatCategory, date};
use crate::i18n;
use jiff::civil::Date;

#[derive(Default)]
struct Findings(Vec<Issue>);

impl Findings {
    fn warning(&mut self, path: impl Into<Place>, message: String) {
        self.0.push(Issue {
            severity: Severity::Warning,
            path: path.into(),
            message,
        });
    }

    fn error(&mut self, path: impl Into<Place>, message: impl Into<String>) {
        self.0.push(Issue {
            severity: Severity::Error,
            path: path.into(),
            message: message.into(),
        });
    }
}

fn digits(value: &str, count: usize) -> bool {
    value.len() == count && value.bytes().all(|b| b.is_ascii_digit())
}

fn valid_ico(id: &str) -> bool {
    if !digits(id, 8) {
        return false;
    }
    let sum: u16 = id.bytes().zip((2..=8).rev()).map(|(digit, weight)| u16::from(digit - b'0') * weight).sum();
    (11 - sum % 11) % 10 == u16::from(id.as_bytes()[7] - b'0')
}

fn slovak_party(party: Node<'_>, path: &str, issues: &mut Findings) -> bool {
    let address = party.one(CAC, "PostalAddress");
    for field in ["StreetName", "CityName", "PostalZone"] {
        if address.as_ref().ok().and_then(|address| address.value(field).ok()).is_none() {
            issues.error(format!("{path}/cac:PostalAddress/cbc:{field}"), i18n::text("server-invoice-address"));
        }
    }
    let endpoint = party.one(CBC, "EndpointID");
    if !endpoint.is_ok_and(|node| node.attribute("schemeID").ok() == Some("0245")
        && node.text().is_ok_and(|id| digits(id, 10)))
    {
        issues.error(format!("{path}/cbc:EndpointID"), i18n::text("server-invoice-endpoint"));
    }
    let mut registered = false;
    for company in party.children(CAC, "PartyLegalEntity").flat_map(|entity| entity.children(CBC, "CompanyID")) {
        if company.attribute("schemeID").is_ok_and(|scheme| scheme != "0158") {
            continue;
        }
        registered = true;
        let id = company.text().unwrap_or_default();
        if !valid_ico(id) {
            let slot = format!("{path}/cac:PartyLegalEntity/cbc:CompanyID");
            if digits(id, 8) {
                issues.warning(slot, i18n::text("server-invoice-ico-check-digit"));
            } else {
                issues.error(slot, i18n::text("server-invoice-ico"));
            }
        }
    }
    registered
}

fn tax_point(root: Node<'_>, issue_date: Date, issues: &mut Findings) {
    let path = "cbc:TaxPointDate";
    let Ok(point) = root.optional_value("TaxPointDate").and_then(|v| v.map(date).transpose()) else {
        issues.error(path, i18n::text("server-invoice-invalid-tax-date"));
        return;
    };
    let coded = root.has_tax_point_code();
    if point.is_some() && coded {
        issues.error("cac:InvoicePeriod/cbc:DescriptionCode", i18n::text("server-invoice-tax-date-code"));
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

fn category(node: Node<'_>) -> Option<VatCategory> {
    VatCategory::parse(node.value("ID").ok()?).ok()
}

pub(super) fn validate(root: Node<'_>, sending_on: Option<Date>) -> Vec<Issue> {
    let mut issues = Findings::default();
    let credit = super::super::correction::is_credit_note(root.0);
    let invoice = root.0.name.namespace.as_deref() == Some(INVOICE) && root.0.name.local == "Invoice"
        && matches!(root.value("InvoiceTypeCode"), Ok("380" | "384"));
    if !(invoice || credit) || root.children(CBC, if credit { "InvoiceTypeCode" } else { "CreditNoteTypeCode" }).next().is_some()
        || root.children(CAC, if credit { "InvoiceLine" } else { "CreditNoteLine" }).next().is_some()
    {
        let path = if root.0.name.namespace.as_deref() == Some(CREDIT_NOTE) { "cbc:CreditNoteTypeCode" } else { "cbc:InvoiceTypeCode" };
        issues.error(path, i18n::text("server-peppol-document-type"));
        return issues.0;
    }
    let groups = root.children(CAC, "TaxTotal").enumerate().flat_map(|(total, node)| {
        node.children(CAC, "TaxSubtotal").enumerate().flat_map(move |(subtotal, node)| {
            node.children(CAC, "TaxCategory").map(move |group| (total + 1, subtotal + 1, group))
        })
    }).collect::<Vec<_>>();
    let lines = root.children(CAC, if credit { "CreditNoteLine" } else { "InvoiceLine" })
        .flat_map(|line| line.children(CAC, "Item")).flat_map(|item| item.children(CAC, "ClassifiedTaxCategory"));
    let adjustments = root.children(CAC, "AllowanceCharge").flat_map(|entry| entry.children(CAC, "TaxCategory"));
    let categories = groups.iter().map(|&(_, _, group)| group).chain(lines).chain(adjustments).filter_map(category).collect::<Vec<_>>();
    let outside = categories.contains(&VatCategory::OutsideScope);
    let mut seller_sk = false;
    for role in ["AccountingSupplierParty", "AccountingCustomerParty", "TaxRepresentativeParty"] {
        let representative = role == "TaxRepresentativeParty";
        let seller = role == "AccountingSupplierParty";
        let path = if representative { format!("cac:{role}") } else { format!("cac:{role}/cac:Party") };
        let party = root.one(CAC, role).and_then(|node| if representative { Ok(node) } else { node.one(CAC, "Party") });
        let Ok(party) = party else {
            if !representative {
                issues.error(format!("{path}/cbc:EndpointID"), i18n::text("server-invoice-routing"));
            }
            continue;
        };
        let sk = party.one(CAC, "PostalAddress").and_then(|address| address.one(CAC, "Country"))
            .and_then(|country| country.value("IdentificationCode")).is_ok_and(|code| code == "SK");
        let registered = sk && !representative && slovak_party(party, &path, &mut issues);
        let mut vat = false;
        for (index, scheme) in party.children(CAC, "PartyTaxScheme").enumerate() {
            let code = scheme.one(CAC, "TaxScheme").and_then(|tax| tax.value("ID"));
            let id = scheme.value("CompanyID").unwrap_or_default();
            let slot = || Place::Written(format!("{path}/cac:PartyTaxScheme[{}]/cbc:CompanyID", index + 1));
            match code {
                Ok("VAT") => {
                    vat = true;
                    if outside {
                        issues.error(slot(), i18n::text("server-invoice-outside-vat"));
                    } else if sk && !id.strip_prefix("SK").is_some_and(|number| digits(number, 10)) {
                        issues.error(slot(), i18n::text("server-invoice-invalid-sk-vat"));
                    }
                }
                Ok("TAX") if sk && !digits(id, 10) => issues.error(slot(), i18n::text("server-invoice-dic")),
                _ => {}
            }
        }
        if seller {
            seller_sk = sk;
            if sk && !outside && !vat && categories.contains(&VatCategory::Standard) {
                issues.error(format!("{path}/cac:PartyTaxScheme/cbc:CompanyID"), i18n::text("server-invoice-seller-sk-vat"));
            }
        } else if sk && !representative && !registered && !vat {
            issues.warning(format!("{path}/cac:PartyLegalEntity/cbc:CompanyID"), i18n::text(if outside {
                "server-invoice-buyer-ico"
            } else {
                "server-invoice-buyer-id"
            }));
        }
    }
    if (credit && seller_sk || super::super::correction::is_correction(root.0))
        && root.one(CAC, "BillingReference").and_then(|reference| reference.one(CAC, "InvoiceDocumentReference"))
            .and_then(|reference| reference.value("ID")).is_err()
    {
        issues.error("cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID", i18n::text("server-invoice-original-number"));
    }
    match super::super::correction::issue_date(root) {
        Ok(issue_date) if seller_sk => {
            tax_point(root, issue_date, &mut issues);
            if sending_on.is_some_and(|today| today != issue_date) {
                issues.warning("cbc:IssueDate", i18n::text("server-invoice-send-date"));
            }
        }
        Ok(_) => {}
        Err(error) => issues.error("cbc:IssueDate", error.message()),
    }
    if seller_sk {
        if root.value("DocumentCurrencyCode").is_ok_and(|currency| currency != "EUR")
            && (root.value("TaxCurrencyCode").ok() != Some("EUR") || !root.children(CAC, "TaxTotal")
                .any(|total| total.one(CBC, "TaxAmount").and_then(|amount| amount.attribute("currencyID")).ok() == Some("EUR")))
        {
            issues.error("cbc:TaxCurrencyCode", i18n::text("server-invoice-eur-tax"));
        }
        for (total, subtotal, group) in groups {
            if category(group) == Some(VatCategory::ReverseCharge)
                && !group.value("TaxExemptionReason").is_ok_and(|text| text.to_lowercase().contains("prenesenie daňovej povinnosti"))
            {
                issues.error(Place::Written(format!("cac:TaxTotal[{total}]/cac:TaxSubtotal[{subtotal}]/cac:TaxCategory/cbc:TaxExemptionReason")),
                    i18n::text("server-invoice-reverse-charge"));
            }
        }
    }
    issues.0
}

#[cfg(test)]
mod tests;
