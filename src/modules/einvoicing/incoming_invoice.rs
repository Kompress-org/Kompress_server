//! Validate outgoing Peppol invoices and credit notes.

use std::collections::{HashMap, HashSet};

use common::iso_money::{
    IsoMoney, can_pad_to_currency, money_from_decimal, parse_decimal_exact,
};
use jiff::civil::Date;
use rust_decimal::{Decimal, RoundingStrategy};
use tonic::Status;

use super::format::{Issue, Severity};
use super::invoice_validation::{Adjustment, AdjustmentKind, Pricing, Validator, add};
use super::protocol::Protocol;
use super::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::modules::xml::{XmlElement, invalid_document};

#[derive(Clone, Copy)]
pub(super) struct Node<'a>(pub(super) &'a XmlElement);

impl<'a> Node<'a> {
    pub(super) fn children(self, ns: &'static str, name: &'static str) -> impl Iterator<Item = Self> {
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

    pub(super) fn one(self, ns: &'static str, name: &'static str) -> Result<Self, Status> {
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

    pub(super) fn text(self) -> Result<&'a str, Status> {
        let text = self.0.text.trim();
        if self.0.has_element_children() || text.is_empty() {
            return Err(invalid_document(format!(
                "invalid text in {}",
                self.0.name.local
            )));
        }
        Ok(text)
    }

    pub(super) fn value(self, name: &'static str) -> Result<&'a str, Status> {
        self.one(CBC, name)?.text()
    }

    pub(super) fn optional_value(self, name: &'static str) -> Result<Option<&'a str>, Status> {
        self.optional(CBC, name)?.map(Node::text).transpose()
    }

    pub(super) fn decimal(self) -> Result<Decimal, Status> {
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
        let money = self.price(currency)?;
        if money.amount().scale() > 2 {
            return Err(invalid_document(format!(
                "too many decimals in {}",
                self.0.name.local
            )));
        }
        Ok(money)
    }

    // The two-decimal limits on totals do not apply to unit prices.
    fn price(self, currency: &str) -> Result<IsoMoney, Status> {
        if self.attribute("currencyID")? != currency {
            return Err(invalid_document(format!(
                "wrong currency on {}",
                self.0.name.local
            )));
        }
        let money = money_from_decimal(self.decimal()?, currency).map_err(invalid_document)?;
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

pub(super) fn date(text: &str) -> Result<Date, Status> {
    text.parse::<Date>()
        .ok()
        .filter(|date| date.to_string() == text)
        .ok_or_else(|| invalid_document("invalid invoice date"))
}

fn due_date(root: Node<'_>) -> Result<(), Status> {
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
    Ok(())
}

fn address(node: Node<'_>) -> Result<Option<&str>, Status> {
    for name in ["StreetName", "AdditionalStreetName", "CityName", "PostalZone", "CountrySubentity"] {
        node.optional_value(name)?;
    }
    for line in node.children(CAC, "AddressLine") {
        line.value("Line")?;
    }
    node.optional(CAC, "Country")?.map(|country| country.value("IdentificationCode")).transpose()
}

fn payment(node: Node<'_>) -> Result<(), Status> {
    let account = node.optional(CAC, "PayeeFinancialAccount")?;
    node.value("PaymentMeansCode")?;
    if let Some(account) = account {
        account.value("ID")?;
        account.optional_value("Name")?;
    }
    node.optional_value("PaymentID")?;
    Ok(())
}

pub(super) fn party<'a>(root: Node<'a>, role: &'static str) -> Result<(String, Option<&'a str>), Status> {
    let party = root.one(CAC, role)?.one(CAC, "Party")?;
    party.one(CAC, "PartyLegalEntity")?.value("RegistrationName")?;
    let endpoint = party.one(CBC, "EndpointID")?;
    let scheme = endpoint.attribute("schemeID")?;
    if scheme.contains(':') || scheme.contains(char::is_whitespace) {
        return Err(invalid_document("invalid participant scheme"));
    }
    Ok((format!("{scheme}:{}", endpoint.text()?), party_details(party)?))
}

fn party_details(party: Node<'_>) -> Result<Option<&str>, Status> {
    for taxation in party.children(CAC, "PartyTaxScheme") {
        if taxation.one(CAC, "TaxScheme")?.value("ID")? == "VAT" {
            taxation.value("CompanyID")?;
        }
    }
    Ok(party.optional(CAC, "PostalAddress")?.map(address).transpose()?.flatten())
}

fn party_name(node: Node<'_>) -> Result<&str, Status> {
    node.one(CAC, "PartyName")?.value("Name")
}

fn delivery_address(delivery: Node<'_>) -> Result<(), Status> {
    if let Some(location) = delivery.optional(CAC, "DeliveryLocation")? {
        location.optional(CAC, "Address")?.map(address).transpose()?;
    }
    Ok(())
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

    // BR-CO-17 applies rounding to the category total. Keep the product and
    // division by 100 exact until that point, even for signed taxable amounts.
    fn exact_tax(self, taxable: IsoMoney) -> Result<Decimal, Status> {
        let rate = self.rate.unwrap_or_default().normalize();
        let base = taxable.amount().normalize();
        base.mantissa()
            .checked_mul(rate.mantissa())
            .and_then(|value| {
                Decimal::try_from_i128_with_scale(value, base.scale() + rate.scale() + 2).ok()
            })
            .ok_or_else(|| invalid_document("VAT calculation exceeds decimal precision"))
    }

    fn tax(self, taxable: IsoMoney) -> Result<IsoMoney, Status> {
        let exact = self.exact_tax(taxable)?;
        let currency = taxable.currency();
        Ok(IsoMoney::from_decimal(
            exact.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero),
            currency,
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

fn adjustment(node: Node<'_>, currency: &str) -> Result<Adjustment, Status> {
    let kind = match node.value("ChargeIndicator")? {
        "true" => AdjustmentKind::Charge,
        "false" => AdjustmentKind::Allowance,
        _ => return Err(invalid_document("invalid ChargeIndicator")),
    };
    let base = node.optional_amount("BaseAmount", currency)?;
    let percentage = node.optional(CBC, "MultiplierFactorNumeric")?.map(Node::decimal).transpose()?;
    if base.is_some() != percentage.is_some() {
        return Err(invalid_document("AllowanceCharge requires BaseAmount and MultiplierFactorNumeric together"));
    }
    let amount = node.amount("Amount", currency)?;
    node.optional_value("AllowanceChargeReason")?;
    node.optional_value("AllowanceChargeReasonCode")?;
    Ok(Adjustment { kind, amount, base, percentage })
}

fn pricing(
    line: Node<'_>, currency: &str, unit: &str,
) -> Result<Pricing, Status> {
    let price = line.one(CAC, "Price")?;
    let unit_price = price.one(CBC, "PriceAmount")?.price(currency)?;
    if *unit_price.amount() < Decimal::ZERO {
        return Err(invalid_document("negative PriceAmount"));
    }
    let mut base_quantity = Decimal::ONE;
    if let Some(base) = price.optional(CBC, "BaseQuantity")? {
        base_quantity = base.decimal()?;
        if base.0.attributes.iter().any(|(name, _)| name.namespace.is_none() && name.local == "unitCode")
            && base.attribute("unitCode")? != unit
        {
            return Err(invalid_document("BaseQuantity unitCode differs from the quantity unit"));
        }
    }
    let (price_discount, gross_price) = match price.optional(CAC, "AllowanceCharge")? {
        Some(discount) => {
            if discount.value("ChargeIndicator")? != "false" {
                return Err(invalid_document("a price may have a discount but no charge"));
            }
            let amount = discount.one(CBC, "Amount")?.price(currency)?;
            let gross = discount.optional(CBC, "BaseAmount")?
                .map(|node| node.price(currency)).transpose()?;
            if *amount.amount() < Decimal::ZERO || gross.is_some_and(|value| *value.amount() < Decimal::ZERO) {
                return Err(invalid_document("negative gross price or price discount"));
            }
            (Some(amount), gross)
        }
        None => (None, None),
    };
    let adjustments = line.children(CAC, "AllowanceCharge")
        .map(|node| adjustment(node, currency))
        .collect::<Result<_, _>>()?;
    Ok(Pricing {
        unit_price, base_quantity,
        gross_price, price_discount, adjustments,
    })
}

fn vat_total<'a>(
    root: Node<'a>,
    net: IsoMoney,
    mut taxable: HashMap<Vat<'a>, IsoMoney>,
    checks: &mut Validator,
) -> Result<IsoMoney, Status> {
    let currency = net.currency().iso_alpha_code;
    let zero = IsoMoney::from_decimal(Decimal::ZERO, net.currency());
    let mut accounting = root.optional_value("TaxCurrencyCode")?;
    let mut document = None;
    for (index, total) in root.children(CAC, "TaxTotal").enumerate() {
        let amount = total.one(CBC, "TaxAmount")?;
        let code = amount.attribute("currencyID")?;
        let tax = amount.money(code)?;
        if code == currency && document.is_none() {
            document = Some((total, tax, format!("cac:TaxTotal[{}]", index + 1)));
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
    let (total, tax, path) =
        document.ok_or_else(|| invalid_document("missing VAT in document currency"))?;
    let mut categories = HashSet::new();
    let mut sum_tax = zero;
    let mut sum_net = zero;
    for (index, part) in total.children(CAC, "TaxSubtotal").enumerate() {
        let group = format!("{path}/cac:TaxSubtotal[{}]", index + 1);
        let vat = Vat::read(part.one(CAC, "TaxCategory")?)?;
        if !categories.insert(vat) {
            return Err(invalid_document("duplicate VAT category and rate"));
        }
        let base = part.amount("TaxableAmount", currency)?;
        let amount = part.amount("TaxAmount", currency)?;
        checks.check(
            format!("{group}/cbc:TaxableAmount"),
            base,
            taxable.remove(&vat).unwrap_or(zero),
        )?;
        checks.check(format!("{group}/cbc:TaxAmount"), amount, vat.tax(base)?)?;
        sum_net = add(sum_net, base)?;
        sum_tax = add(sum_tax, amount)?;
    }
    if categories.is_empty() || !taxable.is_empty() {
        return Err(invalid_document("missing VAT category in breakdown"));
    }
    checks.check(format!("{path}/cac:TaxSubtotal/cbc:TaxableAmount"), sum_net, net)?;
    checks.check(format!("{path}/cbc:TaxAmount"), tax, sum_tax)?;
    Ok(tax)
}

fn claims_billing(document: &XmlElement) -> bool {
    const BILLING: &str = "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
    const PROFILE: &str = "urn:fdc:peppol.eu:2017:poacc:billing:";
    let node = Node(document);
    node.children(CBC, "CustomizationID").any(|id| id.0.text.trim().starts_with(BILLING))
        || node.children(CBC, "ProfileID").any(|id| id.0.text.trim().starts_with(PROFILE))
}

/// None means this channel and document are outside Peppol Billing.
/// A clean calculation still requires validation by the sending provider.
pub(super) fn validate_outgoing(document: &XmlElement, protocol: Protocol) -> Option<Vec<Issue>> {
    if protocol.postman().is_none() && !claims_billing(document) && !super::correction::is_correction(document) {
        return None;
    }
    let mut path = document.name.local.clone();
    Some(match read(document, &mut path) {
        Ok(issues) => issues,
        Err(error) => vec![Issue {
            severity: Severity::Error,
            path,
            message: error.message().to_owned(),
        }],
    })
}

fn read(document: &XmlElement, path: &mut String) -> Result<Vec<Issue>, Status> {
    let root = Node(document);
    let mut checks = Validator::default();
    let (line_name, quantity_name) = match (
        document.name.namespace.as_deref(),
        document.name.local.as_str(),
    ) {
        (Some(INVOICE), "Invoice")
            if matches!(root.value("InvoiceTypeCode")?, "380" | "384")
                && root.optional(CBC, "CreditNoteTypeCode")?.is_none()
                && root.children(CAC, "CreditNoteLine").next().is_none() =>
        {
            if super::correction::is_correction(document) {
                super::correction::read_reference(document)?;
            }
            ("InvoiceLine", "InvoicedQuantity")
        }
        (Some(CREDIT_NOTE), "CreditNote")
            if root.value("CreditNoteTypeCode")? == "381"
                && root.optional(CBC, "InvoiceTypeCode")?.is_none()
                && root.children(CAC, "InvoiceLine").next().is_none() =>
        {
            ("CreditNoteLine", "CreditedQuantity")
        }
        _ => {
            return Err(invalid_document(crate::i18n::text("server-peppol-document-type")));
        }
    };
    for name in ["CustomizationID", "ProfileID", "UBLVersionID"] {
        root.optional_value(name)?;
    }
    party(root, "AccountingSupplierParty")?;
    party(root, "AccountingCustomerParty")?;
    let representative = root.optional(CAC, "TaxRepresentativeParty")?;
    root.optional(CAC, "PayeeParty")?.map(party_name).transpose()?;
    root.optional(CAC, "Delivery")?.map(delivery_address).transpose()?;
    root.children(CAC, "PaymentMeans").try_for_each(payment)?;
    let currency = root.value("DocumentCurrencyCode")?;
    let zero = money_from_decimal(Decimal::ZERO, currency).map_err(invalid_document)?;
    let mut taxable = HashMap::new();
    let mut line_ids = HashSet::new();
    let mut line_total = zero;
    for (index, line) in root.children(CAC, line_name).enumerate() {
        *path = format!("cac:{line_name}[{}]", index + 1);
        let id = line.value("ID")?;
        if !line_ids.insert(id) {
            return Err(invalid_document("duplicate invoice line ID"));
        }
        let quantity = line.one(CBC, quantity_name)?;
        let item = line.one(CAC, "Item")?;
        item.value("Name")?;
        item.optional_value("Description")?;
        let vat = Vat::read(item.one(CAC, "ClassifiedTaxCategory")?)?;
        let units = quantity.decimal()?;
        let unit = quantity.attribute("unitCode")?;
        let price = pricing(line, currency, unit)?;
        let amount = line.amount("LineExtensionAmount", currency)?;
        checks.line(&format!("{path}/"), &price, units, amount)?;
        // The supplier's declared amounts drive all subsequent reconciliations.
        line_total = add(line_total, amount)?;
        vat.record(&mut taxable, amount)?;
    }
    if line_ids.is_empty() {
        return Err(invalid_document("missing invoice lines"));
    }

    let mut adjustments = Vec::new();
    for (index, node) in root.children(CAC, "AllowanceCharge").enumerate() {
        *path = format!("cac:AllowanceCharge[{}]", index + 1);
        let vat = Vat::read(node.one(CAC, "TaxCategory")?)?;
        let item = adjustment(node, currency)?;
        vat.record(&mut taxable, item.signed())?;
        adjustments.push(item);
    }
    let (allowance_sum, charge_sum) = checks.adjustments(&adjustments, "", zero)?;

    *path = "cac:LegalMonetaryTotal".into();
    let totals = root.one(CAC, "LegalMonetaryTotal")?;
    let allowances = totals.optional_amount("AllowanceTotalAmount", currency)?;
    let charges = totals.optional_amount("ChargeTotalAmount", currency)?;
    let net = totals.amount("TaxExclusiveAmount", currency)?;
    let gross = totals.amount("TaxInclusiveAmount", currency)?;
    let prepaid = totals.optional_amount("PrepaidAmount", currency)?;
    let rounding = totals.optional_amount("PayableRoundingAmount", currency)?;
    let payable = totals.amount("PayableAmount", currency)?;
    checks.check(
        "cac:LegalMonetaryTotal/cbc:LineExtensionAmount",
        totals.amount("LineExtensionAmount", currency)?,
        line_total,
    )?;
    checks.check(
        "cac:LegalMonetaryTotal/cbc:AllowanceTotalAmount",
        allowances.unwrap_or(zero),
        allowance_sum,
    )?;
    checks.check(
        "cac:LegalMonetaryTotal/cbc:ChargeTotalAmount",
        charges.unwrap_or(zero), charge_sum,
    )?;
    checks.check(
        "cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount",
        net,
        add(add(line_total, -allowance_sum)?, charge_sum)?,
    )?;
    *path = "cac:TaxTotal".into();
    let tax = vat_total(root, net, taxable, &mut checks)?;
    *path = "cac:LegalMonetaryTotal".into();
    checks.check("cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount", gross, add(net, tax)?)?;
    checks.check(
        "cac:LegalMonetaryTotal/cbc:PayableAmount",
        payable,
        add(
            add(gross, -prepaid.unwrap_or(zero))?,
            rounding.unwrap_or(zero),
        )?,
    )?;

    *path = document.name.local.clone();
    for reference in root.children(CAC, "BillingReference") {
        let previous = reference.one(CAC, "InvoiceDocumentReference")?;
        previous.value("ID")?;
    }
    root.value("ID")?;
    date(root.value("IssueDate")?)?;
    due_date(root)?;
    root.optional_value("BuyerReference")?;
    root.optional(CAC, "OrderReference")?.map(|order| order.value("ID")).transpose()?;
    representative.map(party_name).transpose()?;
    representative.map(party_details).transpose()?;
    Ok(checks.issues)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::iso_money::money_to_proto;
    use crate::modules::xml;
    use crate::modules::einvoicing::tests::database::{EXPECTED, FULL_CREDIT_NOTE, FULL_INVOICE};

    fn blocked(xml: &str) -> bool {
        !validate_outgoing(&xml::parse(xml).unwrap(), Protocol::SapiSk).unwrap().is_empty()
    }

    #[test]
    fn rejects_price_and_percentage_discrepancies() {
        for (price, expected) in [
            ("11.998", "119.98"),
            ("12.002", "120.02"),
            ("12.00201", "120.02"),
            ("11.99799", "119.98"),
            ("15.00", "150.00"),
        ] {
            let xml = EXPECTED.replace(">12.00</cbc:PriceAmount>", &format!(">{price}</cbc:PriceAmount>"));
            let sent = validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::HttpPost).unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].severity, Severity::Error);
            assert_eq!(sent[0].path, "cac:InvoiceLine[1]/cbc:LineExtensionAmount");
            assert!(sent[0].message.contains(expected));
        }
        for percent in ["5.02", "5.02001"] {
            let xml = FULL_INVOICE.replace(">5</cbc:MultiplierFactorNumeric>", &format!(">{percent}</cbc:MultiplierFactorNumeric>"));
            assert_eq!(validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::HttpPost).unwrap()[0].severity, Severity::Error);
        }
    }

    #[test]
    fn reconciles_fractional_prices_and_signed_quantities_without_rounding_unit_prices() {
        let divided = EXPECTED
            .replace(">10</cbc:InvoicedQuantity>", ">360</cbc:InvoicedQuantity>")
            .replace(">12.00</cbc:PriceAmount>", ">1.00001</cbc:PriceAmount><cbc:BaseQuantity>3</cbc:BaseQuantity>");
        assert!(validate_outgoing(&xml::parse(&divided).unwrap(), Protocol::HttpPost).unwrap().is_empty());
        let signed = FULL_CREDIT_NOTE
            .replace(">10.00<", ">-10.00<")
            .replace(">2.30<", ">-2.30<")
            .replace(">12.30<", ">-12.30<")
            .replace(">1</cbc:CreditedQuantity>", ">-3</cbc:CreditedQuantity>")
            .replace(">-10.00</cbc:PriceAmount>", ">10</cbc:PriceAmount><cbc:BaseQuantity>3</cbc:BaseQuantity>");
        assert!(validate_outgoing(&xml::parse(&signed).unwrap(), Protocol::SapiSk).unwrap().is_empty());
    }

    #[test]
    fn rejects_missing_or_ambiguous_prices_and_incomplete_adjustments() {
        for (old, new) in [
            ("<cbc:PriceAmount currencyID=\"EUR\">50.00</cbc:PriceAmount>", ""),
            (">50.00</cbc:PriceAmount>", ">-50.00</cbc:PriceAmount>"),
            ("EUR\">50.00</cbc:PriceAmount>", "USD\">50.00</cbc:PriceAmount>"),
            (">1</cbc:BaseQuantity>", ">0</cbc:BaseQuantity>"),
            (">1</cbc:BaseQuantity>", ">-1</cbc:BaseQuantity>"),
            ("BaseQuantity unitCode=\"H87\"", "BaseQuantity unitCode=\"C62\""),
            ("</cbc:BaseQuantity>", "</cbc:BaseQuantity><cbc:BaseQuantity>1</cbc:BaseQuantity>"),
            ("<cbc:MultiplierFactorNumeric>5</cbc:MultiplierFactorNumeric>", ""),
            ("<cbc:BaseAmount currencyID=\"EUR\">100.00</cbc:BaseAmount>", ""),
            (">false</cbc:ChargeIndicator>", ">0</cbc:ChargeIndicator>"),
            (">60.00</cbc:BaseAmount>", ">-60.00</cbc:BaseAmount>"),
        ] {
            let xml = FULL_INVOICE.replacen(old, new, 1);
            assert_ne!(xml, FULL_INVOICE);
            assert!(!validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::SapiSk).unwrap().is_empty(), "{old}");
        }
        let xml = FULL_INVOICE.replace("false</cbc:ChargeIndicator>", "true</cbc:ChargeIndicator>");
        let issues = validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::SapiSk).unwrap();
        assert_eq!(issues[0].path, "cac:InvoiceLine[1]");
    }

    #[test]
    fn peppol_extensions_and_sapi_cannot_bypass_validation_by_changing_the_identifier() {
        let invalid = EXPECTED.replace(">12.00</cbc:PriceAmount>", ">15.00</cbc:PriceAmount>");
        let extension = invalid.replace("billing:3.0", "billing:3.0#conformant#example");
        assert!(!validate_outgoing(&xml::parse(&extension).unwrap(), Protocol::HttpPost).unwrap().is_empty());
        let changed = invalid.replace("billing:3.0", "other");
        assert!(!validate_outgoing(&xml::parse(&changed).unwrap(), Protocol::HttpPost).unwrap().is_empty());
        let other = xml::parse(&changed.replace("billing:01:1.0", "other")).unwrap();
        assert!(validate_outgoing(&other, Protocol::HttpPost).is_none());
        assert!(!validate_outgoing(&other, Protocol::SapiSk).unwrap().is_empty());
        assert!(validate_outgoing(&xml::parse("<Invoice/>").unwrap(), Protocol::HttpPost).is_none());
    }

    #[test]
    fn refuses_ambiguous_documents_and_unsupported_types() {
        assert!(!blocked(EXPECTED));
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
            (">380<", ">389<"),
            (">Consulting<", "><cbc:ID>mixed</cbc:ID><"),
            ("<cbc:ID>2</cbc:ID>", "<cbc:ID>1</cbc:ID>"),
            (">10</cbc:InvoicedQuantity>", ">1_0</cbc:InvoicedQuantity>"),
        ] {
            let xml = EXPECTED.replacen(old, new, 1);
            assert_ne!(xml, EXPECTED);
            assert!(blocked(&xml), "accepted change to {old}");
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
            assert!(blocked(&xml), "accepted change to {old}");
        }
    }

    #[test]
    fn requires_vat_breakdown_matching_lines_and_category_rates() {
        let mut missing = EXPECTED.to_owned();
        let start = missing.find("<cac:TaxSubtotal>").unwrap();
        let end = missing.find("</cac:TaxSubtotal>").unwrap() + "</cac:TaxSubtotal>".len();
        missing.replace_range(start..end, "");
        assert!(blocked(&missing));
        let different_rate = EXPECTED.replacen(">23</cbc:Percent>", ">22</cbc:Percent>", 1);
        assert!(blocked(&different_rate));
        let wrong_tax = EXPECTED.replace(">23</cbc:Percent>", ">22</cbc:Percent>");
        assert!(blocked(&wrong_tax));
        let zero_rate = EXPECTED
            .replace(">S</cbc:ID>", ">Z</cbc:ID>")
            .replace(">23</cbc:Percent>", ">0</cbc:Percent>");
        assert!(blocked(&zero_rate));
        let exempt = zero_rate
            .replace(">34.50<", ">0<")
            .replace(">184.50<", ">150<");
        assert!(!blocked(&exempt));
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
            let away = eur(Decimal::new(sign * 35, 2));
            let even = eur(Decimal::new(sign * 34, 2));
            assert_eq!(vat.tax(base).unwrap(), away);
            assert_ne!(vat.tax(base).unwrap(), even);
        }
        let max = eur(Decimal::MAX);
        assert!(add(max, eur(Decimal::new(1, 2))).is_err());
        assert!(add(-max, -max).is_err());
        assert!(vat.exact_tax(max).is_err());
    }
}
