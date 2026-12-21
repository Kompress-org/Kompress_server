//! Cross-field rules that must run on the issued values, regardless of
//! which application populated the tables. Incoming parsing stays separate.
use super::{Adjustment, AdjustmentKind, CAC, CBC, Decimal, Invoice, Kind, Node, Status, invalid_document};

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
        return Err(invalid_document("Invalid allowance or charge reason code"));
    }
    Ok(())
}

fn registration(party: Node<'_>) -> Result<Option<&str>, Status> {
    party
        .one(CAC, "PartyLegalEntity")?
        .optional_value("CompanyID")
}

fn slovak_party(party: Node<'_>) -> Result<(), Status> {
    let address = party.one(CAC, "PostalAddress")?;
    for field in ["StreetName", "CityName", "PostalZone"] {
        address.value(field)?;
    }
    if let Some(company) = party.one(CAC, "PartyLegalEntity")?.optional(CBC, "CompanyID")?
        && company.attribute("schemeID").ok() == Some("0158")
        && !digits(company.text()?, 8)
    {
        return Err(invalid_document("Invalid Slovak IČO"));
    }
    for scheme in party.children(CAC, "PartyTaxScheme") {
        let id = scheme.value("CompanyID")?;
        if scheme.one(CAC, "TaxScheme")?.value("ID")? == "VAT"
            && !id.strip_prefix("SK").is_some_and(|number| digits(number, 10))
        {
            return Err(invalid_document("Invalid Slovak IČ DPH"));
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

pub(super) fn validate(root: Node<'_>, invoice: &Invoice) -> Result<(), Status> {
    if !matches!(invoice.kind, Kind::Invoice) {
        return Ok(());
    }
    if *invoice.payable.0.amount() > Decimal::ZERO
        && root.optional_value("DueDate")?.is_none()
        && root
            .optional(CAC, "PaymentTerms")?
            .map(|terms| terms.value("Note"))
            .transpose()?
            .is_none()
    {
        return Err(invalid_document(
            "BR-CO-25 requires DueDate or PaymentTerms",
        ));
    }
    for payment in root.children(CAC, "PaymentMeans") {
        match payment.value("PaymentMeansCode")? {
            "30" | "58" => {
                payment
                    .one(CAC, "PayeeFinancialAccount")?
                    .value("ID")
                    .map_err(|_| invalid_document("BR-61 requires a payment account"))?;
            }
            "49" | "59" => {
                payment
                    .one(CAC, "PaymentMandate")?
                    .value("ID")
                    .map_err(|_| invalid_document("PEPPOL-EN16931-R061 requires a mandate"))?;
            }
            _ => {}
        }
    }
    for item in &invoice.adjustments {
        adjustment(item, false)?;
    }
    for line in &invoice.lines {
        for item in &line.pricing.adjustments {
            adjustment(item, true)?;
        }
    }

    let seller = root
        .one(CAC, "AccountingSupplierParty")?
        .one(CAC, "Party")?;
    let buyer = root
        .one(CAC, "AccountingCustomerParty")?
        .one(CAC, "Party")?;
    let domestic = [&invoice.supplier_details, &invoice.customer_details]
        .iter()
        .all(|party| {
            party
                .address
                .as_ref()
                .is_some_and(|address| address.country == "SK")
        });
    if domestic {
        slovak_party(seller)?;
        slovak_party(buyer)?;
        if invoice.net.0.currency().iso_alpha_code != "EUR"
            && root.optional_value("TaxCurrencyCode")? != Some("EUR")
        {
            return Err(invalid_document(
                "Slovak VAT requires a separate EUR tax total",
            ));
        }
    }
    let seller_vat = !invoice.supplier_details.vat_ids.is_empty();
    let buyer_vat = !invoice.customer_details.vat_ids.is_empty();
    let representative = invoice
        .representative_details
        .as_ref()
        .is_some_and(|party| !party.vat_ids.is_empty());
    let seller_tax = seller
        .children(CAC, "PartyTaxScheme")
        .any(|scheme| scheme.value("CompanyID").is_ok());
    let seller_id = seller.children(CAC, "PartyIdentification").any(|party_id| {
        party_id.one(CBC, "ID").is_ok_and(|id| {
            id.text().is_ok() && id.attribute("schemeID").ok() != Some("SEPA")
        })
    });
    if !seller_vat && registration(seller)?.is_none() && !seller_id {
        return Err(invalid_document("BR-CO-26 requires a seller identifier"));
    }
    for total in root.children(CAC, "TaxTotal") {
        for part in total.children(CAC, "TaxSubtotal") {
            let vat = part.one(CAC, "TaxCategory")?;
            let category = vat.value("ID")?;
            let reason = vat.optional_value("TaxExemptionReason")?;
            let code = vat.optional_value("TaxExemptionReasonCode")?;
            if matches!(category, "S" | "Z" | "E" | "AE") && !seller_tax && !representative {
                return Err(invalid_document("Missing seller tax identifier"));
            }
            if matches!(category, "E" | "AE" | "O") && reason.is_none() && code.is_none() {
                return Err(invalid_document("Missing VAT exemption reason or code"));
            }
            match category {
                "S" | "Z" if reason.is_some() || code.is_some() => {
                    return Err(invalid_document(
                        "BR-S-10 / BR-Z-10 prohibit VAT exemption reasons",
                    ));
                }
                "AE" => {
                    if !buyer_vat && registration(buyer)?.is_none() {
                        return Err(invalid_document(
                            "BR-AE-02 requires buyer VAT or registration ID",
                        ));
                    }
                    if code.is_some_and(|value| value != "VATEX-EU-AE") {
                        return Err(invalid_document(
                            "BR-AE-10 requires a reverse charge reason",
                        ));
                    }
                    if domestic
                        && !reason.is_some_and(|text| {
                            text.to_lowercase()
                                .contains("prenesenie daňovej povinnosti")
                        })
                    {
                        return Err(invalid_document("Missing Slovak reverse charge wording"));
                    }
                }
                "O" => {
                    if invoice.vat_breakdown.len() != 1 || seller_vat || buyer_vat || representative
                    {
                        return Err(invalid_document(
                            "BR-O-02 / BR-O-11 require O alone, without VAT IDs",
                        ));
                    }
                    if code.is_some_and(|value| value != "VATEX-EU-O") {
                        return Err(invalid_document(
                            "BR-O-10 requires a not subject to VAT reason",
                        ));
                    }
                }
                _ => {}
            }
            // P0104 through P0111 constrain these VATEX codes to one category.
            let required = match code {
                Some("VATEX-EU-G") => Some("G"),
                Some("VATEX-EU-O") => Some("O"),
                Some("VATEX-EU-IC") => Some("K"),
                Some("VATEX-EU-AE") => Some("AE"),
                Some("VATEX-EU-D" | "VATEX-EU-F" | "VATEX-EU-I" | "VATEX-EU-J") => Some("E"),
                _ => None,
            };
            if required.is_some_and(|expected| expected != category) {
                return Err(invalid_document(
                    "VAT exemption code does not match the category",
                ));
            }
        }
    }
    Ok(())
}
