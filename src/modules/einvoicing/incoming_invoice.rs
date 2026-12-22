//! Read Peppol invoices and credit notes from the original UBL for both
//! receipt and issuance. Validation never changes the declared amounts.

mod outgoing;
mod vat_category;
use vat_category::VatCategory;

use std::collections::{HashMap, HashSet};

use common::iso_money::{
    IsoMoney, can_pad_to_currency, format_decimal, money_from_decimal, parse_decimal_exact,
};
use jiff::civil::Date;
use rust_decimal::{Decimal, RoundingStrategy};
use tonic::Status;

use super::format::{Issue, Severity};
use super::invoice_validation::{
    Address, Adjustment, AdjustmentKind, Amount, Difference, Direction, Invoice, Kind, Line,
    PartyDetails, Payment, Pricing, Rule, Validator, VatBreakdown, add,
};
use super::protocol::Protocol;
use super::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::modules::xml::{self, XmlElement, invalid_document};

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

    pub(super) fn has_tax_point_code(self) -> bool {
        self.children(CAC, "InvoicePeriod")
            .any(|period| period.children(CBC, "DescriptionCode").next().is_some())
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

    pub(super) fn amount(self, name: &'static str, currency: &str) -> Result<IsoMoney, Status> {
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

fn address(node: Node<'_>) -> Result<Address, Status> {
    let field = |name| node.optional_value(name).map(|value| value.unwrap_or_default().into());
    Ok(Address {
        street: field("StreetName")?,
        additional_street: field("AdditionalStreetName")?,
        lines: node.children(CAC, "AddressLine")
            .map(|line| line.value("Line").map(str::to_owned))
            .collect::<Result<_, _>>()?,
        city: field("CityName")?,
        postal_zone: field("PostalZone")?,
        subdivision: field("CountrySubentity")?,
        country: node.optional(CAC, "Country")?
            .map(|country| country.value("IdentificationCode"))
            .transpose()?.unwrap_or_default().into(),
    })
}

fn payment(node: Node<'_>) -> Result<Payment, Status> {
    let account = node.optional(CAC, "PayeeFinancialAccount")?;
    Ok(Payment {
        code: node.value("PaymentMeansCode")?.into(),
        account_id: account.map(|account| account.value("ID"))
            .transpose()?.unwrap_or_default().into(),
        account_name: account.map(|account| account.optional_value("Name"))
            .transpose()?.flatten().unwrap_or_default().into(),
        reference: node.optional_value("PaymentID")?.unwrap_or_default().into(),
    })
}

pub(super) fn party(root: Node<'_>, role: &'static str) -> Result<(String, String, PartyDetails), Status> {
    let party = root.one(CAC, role)?.one(CAC, "Party")?;
    let name = party
        .one(CAC, "PartyLegalEntity")?
        .value("RegistrationName")?;
    let endpoint = party.one(CBC, "EndpointID")?;
    let scheme = endpoint.attribute("schemeID")?;
    if scheme.contains(':') || scheme.contains(char::is_whitespace) {
        return Err(invalid_document("invalid participant scheme"));
    }
    Ok((name.into(), format!("{scheme}:{}", endpoint.text()?), party_details(party)?))
}

fn party_details(party: Node<'_>) -> Result<PartyDetails, Status> {
    let mut vat_ids = Vec::new();
    for taxation in party.children(CAC, "PartyTaxScheme") {
        if taxation.one(CAC, "TaxScheme")?.value("ID")? == "VAT" {
            vat_ids.push(taxation.value("CompanyID")?.into());
        }
    }
    Ok(PartyDetails {
        vat_ids,
        address: party.optional(CAC, "PostalAddress")?.map(address).transpose()?,
    })
}

fn party_name(node: Node<'_>) -> Result<String, Status> {
    node.one(CAC, "PartyName")?.value("Name").map(str::to_owned)
}

fn delivery_address(delivery: Node<'_>) -> Result<Option<Address>, Status> {
    let Some(location) = delivery.optional(CAC, "DeliveryLocation")? else {
        return Ok(None);
    };
    location.optional(CAC, "Address")?.map(address).transpose()
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Vat {
    category: VatCategory,
    rate: Option<Decimal>,
}

impl Vat {
    fn read(node: Node<'_>) -> Result<Self, Status> {
        if node.one(CAC, "TaxScheme")?.value("ID")? != "VAT" {
            return Err(invalid_document("unsupported tax scheme"));
        }
        let category = VatCategory::parse(node.value("ID")?)?;
        let rate = node
            .optional(CBC, "Percent")?
            .map(Node::decimal)
            .transpose()?;
        if !category.accepts_rate(rate) {
            return Err(invalid_document("unsupported VAT category or rate"));
        }
        Ok(Self { category, rate })
    }

    fn rate_text(self) -> String {
        self.rate.as_ref().map(format_decimal).unwrap_or_default()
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

    fn tax(self, taxable: IsoMoney, declared: IsoMoney, direction: Direction) -> Result<Tax, Status> {
        let exact = self.exact_tax(taxable)?;
        let currency = taxable.currency();
        let calculated = IsoMoney::from_decimal(
            exact.round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero),
            currency,
        );
        if declared == calculated {
            return Ok(Tax::Exact);
        }
        // These two nearest rounding modes disagree only at a midpoint.
        // Compare both to the same exact product, never to a cent tolerance.
        let even = exact.round_dp_with_strategy(2, RoundingStrategy::MidpointNearestEven);
        if direction == Direction::Outgoing
            || !self.rate.is_some_and(|rate| rate > Decimal::ZERO)
            || declared.currency() != currency
            || *declared.amount() != even
            || (!even.is_zero() && even.is_sign_negative() != exact.is_sign_negative())
            || currency.exponent < 2
            || !can_pad_to_currency(&calculated)
        {
            return Ok(Tax::Mismatch(calculated));
        }
        let difference = add(declared, -calculated)?;
        Ok(Tax::Midpoint(Difference {
            category: self.category.code().into(),
            rate: self.rate_text(),
            taxable: Amount(taxable),
            declared: Amount(declared),
            calculated: Amount(calculated),
            difference: Amount(difference),
        }))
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

enum Tax {
    Exact,
    Midpoint(Difference),
    Mismatch(IsoMoney),
}

fn adjustment(node: Node<'_>, currency: &str, vat: Vat) -> Result<Adjustment, Status> {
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
    Ok(Adjustment {
        kind,
        amount: Amount(node.amount("Amount", currency)?),
        base: base.map(Amount),
        percentage,
        reason: node.optional_value("AllowanceChargeReason")?.unwrap_or_default().into(),
        reason_code: node.optional_value("AllowanceChargeReasonCode")?.unwrap_or_default().into(),
        vat_category: vat.category.code().into(),
        vat_rate: vat.rate_text(),
    })
}

fn pricing(
    line: Node<'_>, currency: &str, unit: &str, vat: Vat,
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
            (Some(Amount(amount)), gross.map(Amount))
        }
        None => (None, None),
    };
    let adjustments = line.children(CAC, "AllowanceCharge")
        .map(|node| adjustment(node, currency, vat))
        .collect::<Result<_, _>>()?;
    Ok(Pricing {
        unit_price: Amount(unit_price), base_quantity,
        vat_category: vat.category.code().into(), gross_price, price_discount, adjustments,
    })
}

fn vat_total(
    root: Node<'_>,
    net: IsoMoney,
    mut taxable: HashMap<Vat, IsoMoney>,
    direction: Direction,
    checks: &mut Validator,
) -> Result<(IsoMoney, Vec<VatBreakdown>, Vec<Difference>), Status> {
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
    let mut breakdown = Vec::new();
    let mut differences = Vec::new();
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
            Rule::VatTaxable, format!("{group}/cbc:TaxableAmount"),
            base,
            taxable.remove(&vat).unwrap_or(zero),
        )?;
        match vat.tax(base, amount, direction)? {
            Tax::Exact => {}
            Tax::Midpoint(difference) => differences.push(difference),
            Tax::Mismatch(calculated) => {
                checks.check(Rule::VatTax, format!("{group}/cbc:TaxAmount"), amount, calculated)?;
            }
        }
        sum_net = add(sum_net, base)?;
        sum_tax = add(sum_tax, amount)?;
        breakdown.push(VatBreakdown {
            category: vat.category.code().into(),
            rate: vat.rate_text(),
            taxable: Amount(base),
            tax: Amount(amount),
        });
    }
    if breakdown.is_empty() || !taxable.is_empty() {
        return Err(invalid_document("missing VAT category in breakdown"));
    }
    checks.check(Rule::VatTaxable, format!("{path}/cac:TaxSubtotal/cbc:TaxableAmount"), sum_net, net)?;
    checks.check(Rule::VatTotal, format!("{path}/cbc:TaxAmount"), tax, sum_tax)?;
    Ok((tax, breakdown, differences))
}

pub(super) fn parse(xml: &str) -> Result<Invoice, Status> {
    let document = xml::parse(xml)?;
    if let Some(issue) = super::presets::peppol_reference_issue(&document) {
        return Err(invalid_document(issue.message));
    }
    let mut path = String::new();
    read(&document, Direction::Incoming, &mut path).map_err(|error| {
        if path.is_empty() {
            error
        } else {
            Status::new(error.code(), format!("{path}: {}", error.message()))
        }
    })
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
pub(super) fn validate_outgoing(document: &XmlElement, protocol: Protocol, sending_on: Option<Date>) -> Option<Vec<Issue>> {
    if protocol.postman().is_none() && !claims_billing(document) && !super::correction::is_correction(document) {
        return None;
    }
    let mut path = document.name.local.clone();
    let mut issues = outgoing::payments(Node(document));
    match read(document, Direction::Outgoing, &mut path) {
        Ok(invoice) => {
            issues.extend(outgoing::validate(Node(document), &invoice, sending_on));
            issues.extend(invoice.discrepancies.into_iter().map(|issue| issue.outgoing_issue()));
        }
        Err(error) => issues.push(Issue {
            severity: Severity::Error,
            path,
            message: error.message().to_owned(),
        }),
    }
    Some(issues)
}

fn read(document: &XmlElement, direction: Direction, path: &mut String) -> Result<Invoice, Status> {
    let root = Node(document);
    let mut checks = Validator::new(direction);
    let (kind, line_name, quantity_name) = match (
        document.name.namespace.as_deref(),
        document.name.local.as_str(),
    ) {
        (Some(INVOICE), "Invoice")
            if matches!(root.value("InvoiceTypeCode")?, "380" | "384")
                && root.optional(CBC, "CreditNoteTypeCode")?.is_none()
                && root.children(CAC, "CreditNoteLine").next().is_none() =>
        {
            (
                if super::correction::is_correction(document) {
                    super::correction::read_reference(document)?;
                    Kind::Correction
                } else {
                    Kind::Invoice
                },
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
                Kind::CreditNote,
                "CreditNoteLine",
                "CreditedQuantity",
            )
        }
        _ => {
            return Err(invalid_document(crate::i18n::text("server-peppol-document-type")));
        }
    };
    for name in ["CustomizationID", "ProfileID", "UBLVersionID"] {
        root.optional_value(name)?;
    }
    let (supplier, supplier_id, supplier_details) = party(root, "AccountingSupplierParty")?;
    let (customer, customer_id, customer_details) = party(root, "AccountingCustomerParty")?;
    let representative = root.optional(CAC, "TaxRepresentativeParty")?;
    let payee_name = root.optional(CAC, "PayeeParty")?.map(party_name).transpose()?.unwrap_or_default();
    let delivery_address = root.optional(CAC, "Delivery")?.map(delivery_address).transpose()?.flatten();
    let payments = root.children(CAC, "PaymentMeans").map(payment).collect::<Result<_, _>>()?;
    let currency = root.value("DocumentCurrencyCode")?;
    let zero = money_from_decimal(Decimal::ZERO, currency).map_err(invalid_document)?;
    let mut taxable = HashMap::new();
    let mut lines = Vec::new();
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
        let name = item.value("Name")?;
        let description = match item.optional_value("Description")? {
            Some(detail) if detail != name => format!("{name}\n{detail}"),
            _ => name.into(),
        };
        let vat = Vat::read(item.one(CAC, "ClassifiedTaxCategory")?)?;
        let units = quantity.decimal()?;
        let unit = quantity.attribute("unitCode")?;
        let price = pricing(line, currency, unit, vat)?;
        let amount = line.amount("LineExtensionAmount", currency)?;
        checks.line(&format!("{path}/"), id, &price, units, amount)?;
        // The supplier's declared amounts drive all subsequent reconciliations.
        line_total = add(line_total, amount)?;
        vat.record(&mut taxable, amount)?;
        lines.push(Line {
            id: id.into(),
            description,
            quantity: format_decimal(&units),
            unit: unit.into(),
            net: Amount(amount),
            vat_rate: vat.rate_text(),
            pricing: price,
        });
    }
    if lines.is_empty() {
        return Err(invalid_document("missing invoice lines"));
    }

    let mut adjustments = Vec::new();
    for (index, node) in root.children(CAC, "AllowanceCharge").enumerate() {
        *path = format!("cac:AllowanceCharge[{}]", index + 1);
        let vat = Vat::read(node.one(CAC, "TaxCategory")?)?;
        let item = adjustment(node, currency, vat)?;
        vat.record(&mut taxable, item.signed())?;
        adjustments.push(item);
    }
    let (allowance_sum, charge_sum) = checks.adjustments(&adjustments, "", "", zero)?;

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
        Rule::LineTotal, "cac:LegalMonetaryTotal/cbc:LineExtensionAmount",
        totals.amount("LineExtensionAmount", currency)?,
        line_total,
    )?;
    checks.check(
        Rule::AllowanceTotal, "cac:LegalMonetaryTotal/cbc:AllowanceTotalAmount",
        allowances.unwrap_or(zero),
        allowance_sum,
    )?;
    checks.check(
        Rule::ChargeTotal, "cac:LegalMonetaryTotal/cbc:ChargeTotalAmount",
        charges.unwrap_or(zero), charge_sum,
    )?;
    checks.check(
        Rule::Net, "cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount",
        net,
        add(add(line_total, -allowance_sum)?, charge_sum)?,
    )?;
    *path = "cac:TaxTotal".into();
    let (tax, vat_breakdown, vat_differences) = vat_total(root, net, taxable, direction, &mut checks)?;
    *path = "cac:LegalMonetaryTotal".into();
    checks.check(Rule::Gross, "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount", gross, add(net, tax)?)?;
    checks.check(
        Rule::Payable, "cac:LegalMonetaryTotal/cbc:PayableAmount",
        payable,
        add(
            add(gross, -prepaid.unwrap_or(zero))?,
            rounding.unwrap_or(zero),
        )?,
    )?;

    *path = document.name.local.clone();
    let mut prior_invoice_numbers = Vec::new();
    for reference in root.children(CAC, "BillingReference") {
        let number = reference.one(CAC, "InvoiceDocumentReference")
            .and_then(|previous| previous.value("ID"))
            .map_err(|error| {
                if direction == Direction::Outgoing {
                    *path = "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID".into();
                    invalid_document(crate::i18n::text("server-invoice-original-number"))
                } else {
                    error
                }
            })?;
        prior_invoice_numbers.push(number.to_owned());
    }
    Ok(Invoice {
        kind,
        number: root.value("ID")?.into(),
        issue_date: date(root.value("IssueDate")?)?.to_string(),
        due_date: due_date(root)?,
        supplier,
        supplier_id,
        customer,
        customer_id,
        net: Amount(net),
        tax: Amount(tax),
        gross: Amount(gross),
        payable: Amount(payable),
        lines,
        prepaid: prepaid.map(Amount),
        rounding: rounding.map(Amount),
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
        allowances: allowances.map(Amount),
        charges: charges.map(Amount),
        vat_differences,
        supplier_details,
        customer_details,
        payee_name,
        tax_representative: representative.map(party_name).transpose()?.unwrap_or_default(),
        representative_details: representative.map(party_details).transpose()?,
        delivery_address,
        payments,
        adjustments,
        discrepancies: checks.discrepancies,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::iso_money::money_to_proto;
    use common::proto::kompress::einvoicing as api;
    use crate::modules::einvoicing::tests::database::{EXPECTED, FULL_CREDIT_NOTE, FULL_INVOICE};

    fn blocked(xml: &str) -> bool {
        parse(xml).map(|invoice| invoice.blocked()).unwrap_or(true)
    }

    #[test]
    fn reviews_original_references_lines_and_document_currency_totals() {
        let review = parse(FULL_INVOICE).unwrap();
        assert!(review.consistent());
        assert!(review.discrepancies.is_empty());
        let invoice = review.to_proto();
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
        let line = &invoice.lines[0];
        assert_eq!(line.unit_price.as_ref().unwrap().amount, "50.00");
        assert_eq!(line.base_quantity, "1");
        assert_eq!(line.vat_category, "S");
        assert_eq!(line.gross_price.as_ref().unwrap().amount, "60.00");
        assert_eq!(line.price_discount.as_ref().unwrap().amount, "10.00");
        assert_eq!(line.adjustments[0].kind(), api::AdjustmentKind::Allowance);
        assert_eq!(line.adjustments[0].base.as_ref().unwrap().amount, "100.00");
        assert_eq!(line.adjustments[0].percentage, "5");
        assert_eq!(line.adjustments[0].amount.as_ref().unwrap().amount, "5.00");
        assert_eq!(line.adjustments[0].reason_code, "95");
        assert_eq!(line.adjustments[1].kind(), api::AdjustmentKind::Charge);
        assert_eq!(line.adjustments[1].reason, "Packing");
        assert_eq!(invoice.adjustments[1].reason, "Freight");
        assert_eq!(invoice.supplier_vat_ids, ["SK2020123456"]);
        assert_eq!(invoice.customer_vat_ids, ["SK2020654321"]);
        assert_eq!(invoice.supplier_address.unwrap().lines, ["Gate B"]);
        assert_eq!(invoice.customer_address.unwrap().additional_street, "Hall");
        assert_eq!(invoice.tax_representative, "Representative");
        assert_eq!(invoice.representative_vat_ids, ["SK2022222222"]);
        assert_eq!(invoice.representative_address.unwrap().city, "Žilina");
        assert_eq!(invoice.delivery_address.unwrap().street, "Store 5");
        assert_eq!(invoice.payee_name, "Factor");
        assert_eq!(invoice.payments.len(), 2);
        assert_eq!(invoice.payments[0].account_id, "SK3112000000198742637541");
        assert_eq!(invoice.payments[0].account_name, "Seller account");
        assert_eq!(invoice.payments[0].reference, "VS7");
        assert_eq!(invoice.payments[1].code, "48");
        assert!(invoice.payments[1].account_id.is_empty());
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
    fn raw_price_tolerance_is_inclusive_only_for_received_line_and_percentage_amounts() {
        for (price, expected, warning) in [
            ("11.998", "119.98", true),
            ("12.002", "120.02", true),
            ("12.00201", "120.02", false),
            ("11.99799", "119.98", false),
            ("15.00", "150.00", false),
        ] {
            let xml = EXPECTED.replace(">12.00</cbc:PriceAmount>", &format!(">{price}</cbc:PriceAmount>"));
            let invoice = parse(&xml).unwrap();
            assert_eq!(invoice.blocked(), !warning);
            assert_eq!(invoice.has_warnings(), warning);
            assert!(invoice.consistent());
            let findings = invoice.discrepancies();
            assert_eq!(findings.len(), 1);
            assert_eq!(findings[0].rule(), api::InvoiceRule::LineNet);
            assert_eq!(findings[0].line_id, "1");
            assert_eq!(findings[0].declared.as_ref().unwrap().amount, "120.00");
            assert_eq!(findings[0].calculated.as_ref().unwrap().amount, expected);
            let sent = validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::HttpPost, None).unwrap();
            assert_eq!(sent.len(), 1);
            assert_eq!(sent[0].severity, Severity::Error);
            assert_eq!(sent[0].path, "cac:InvoiceLine[1]/cbc:LineExtensionAmount");
            assert!(sent[0].message.contains(expected));
        }
        for (percent, warning) in [("5.02", true), ("5.02001", false)] {
            let xml = FULL_INVOICE.replace(">5</cbc:MultiplierFactorNumeric>", &format!(">{percent}</cbc:MultiplierFactorNumeric>"));
            let invoice = parse(&xml).unwrap();
            assert_eq!(invoice.blocked(), !warning);
            assert_eq!(invoice.has_warnings(), warning);
            assert_eq!(invoice.discrepancies()[0].rule(), api::InvoiceRule::Adjustment);
            assert_eq!(invoice.discrepancies()[0].line_id, "1");
            assert_eq!(validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::HttpPost, None).unwrap()[0].severity, Severity::Error);
        }
        let xml = FULL_INVOICE.replace(">10</cbc:MultiplierFactorNumeric>", ">9.99</cbc:MultiplierFactorNumeric>");
        let invoice = parse(&xml).unwrap();
        assert!(invoice.has_warnings() && !invoice.blocked());
        assert!(invoice.discrepancies()[0].line_id.is_empty());
        let xml = FULL_INVOICE.replace(">60.00</cbc:BaseAmount>", ">60.01</cbc:BaseAmount>");
        let invoice = parse(&xml).unwrap();
        assert!(invoice.blocked() && !invoice.has_warnings());
        assert_eq!(invoice.discrepancies()[0].rule(), api::InvoiceRule::Price);
    }

    #[test]
    fn reconciles_fractional_prices_and_signed_quantities_without_rounding_unit_prices() {
        let divided = EXPECTED
            .replace(">10</cbc:InvoicedQuantity>", ">360</cbc:InvoicedQuantity>")
            .replace(">12.00</cbc:PriceAmount>", ">1.00001</cbc:PriceAmount><cbc:BaseQuantity>3</cbc:BaseQuantity>");
        let review = parse(&divided).unwrap();
        assert!(review.discrepancies.is_empty());
        let invoice = review.to_proto();
        assert_eq!(invoice.lines[0].unit_price.as_ref().unwrap().amount, "1.00001");
        assert_eq!(invoice.lines[0].base_quantity, "3");
        assert!(validate_outgoing(&xml::parse(&divided).unwrap(), Protocol::HttpPost, None).unwrap().is_empty());
        let signed = FULL_CREDIT_NOTE
            .replace("<cac:PostalAddress>", "<cac:PostalAddress><cbc:StreetName>Main 1</cbc:StreetName><cbc:CityName>Bratislava</cbc:CityName><cbc:PostalZone>81101</cbc:PostalZone>")
            .replace("Buyer a.s.</cbc:RegistrationName>", "Buyer a.s.</cbc:RegistrationName><cbc:CompanyID>87654321</cbc:CompanyID>")
            .replace("<cac:PartyLegalEntity><cbc:RegistrationName>Seller",
                "<cac:PartyTaxScheme><cbc:CompanyID>SK2020123456</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme><cac:PartyLegalEntity><cbc:RegistrationName>Seller")
            .replace(">10.00<", ">-10.00<")
            .replace(">2.30<", ">-2.30<")
            .replace(">12.30<", ">-12.30<")
            .replace(">1</cbc:CreditedQuantity>", ">-3</cbc:CreditedQuantity>")
            .replace(">-10.00</cbc:PriceAmount>", ">10</cbc:PriceAmount><cbc:BaseQuantity>3</cbc:BaseQuantity>");
        assert!(parse(&signed).unwrap().discrepancies.is_empty());
        assert!(validate_outgoing(&xml::parse(&signed).unwrap(), Protocol::SapiSk, None).unwrap().is_empty());
        let changed = signed.replace(">10</cbc:PriceAmount>", ">10.015</cbc:PriceAmount>");
        let finding = parse(&changed).unwrap().discrepancies().remove(0);
        assert_eq!(finding.severity(), api::Severity::Warning);
        assert_eq!(finding.calculated.unwrap().amount, "-10.02");
        assert_eq!(finding.difference.unwrap().amount, "0.02");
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
            assert!(parse(&xml).is_err(), "{old}");
            assert!(!validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::SapiSk, None).unwrap().is_empty(), "{old}");
        }
        let xml = FULL_INVOICE.replace("false</cbc:ChargeIndicator>", "true</cbc:ChargeIndicator>");
        let issues = validate_outgoing(&xml::parse(&xml).unwrap(), Protocol::SapiSk, None).unwrap();
        assert_eq!(issues[0].path, "cac:InvoiceLine[1]");
    }

    #[test]
    fn peppol_extensions_and_sapi_cannot_bypass_validation_by_changing_the_identifier() {
        let invalid = EXPECTED.replace(">12.00</cbc:PriceAmount>", ">15.00</cbc:PriceAmount>");
        let extension = invalid.replace("billing:3.0", "billing:3.0#conformant#example");
        assert!(!validate_outgoing(&xml::parse(&extension).unwrap(), Protocol::HttpPost, None).unwrap().is_empty());
        let changed = invalid.replace("billing:3.0", "other");
        assert!(!validate_outgoing(&xml::parse(&changed).unwrap(), Protocol::HttpPost, None).unwrap().is_empty());
        let other = xml::parse(&changed.replace("billing:01:1.0", "other")).unwrap();
        assert!(validate_outgoing(&other, Protocol::HttpPost, None).is_none());
        assert!(!validate_outgoing(&other, Protocol::SapiSk, None).unwrap().is_empty());
        assert!(validate_outgoing(&xml::parse("<Invoice/>").unwrap(), Protocol::HttpPost, None).is_none());
    }

    #[test]
    fn reads_credit_note_due_date_and_previous_invoice_with_arbitrary_prefixes() {
        let xml = FULL_CREDIT_NOTE
            .replace("cbc:", "basic:")
            .replace("xmlns:cbc=", "xmlns:basic=");
        let credit = parse(&xml).unwrap().to_proto();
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
            assert!(blocked(&xml), "accepted change to {old}");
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
        assert!(parse(&wrong_tax).unwrap().blocked());
        let zero_rate = EXPECTED
            .replace(">S</cbc:ID>", ">Z</cbc:ID>")
            .replace(">23</cbc:Percent>", ">0</cbc:Percent>");
        assert!(parse(&zero_rate).unwrap().blocked());
        let exempt = zero_rate
            .replace(">34.50<", ">0<")
            .replace(">184.50<", ">150<");
        assert_eq!(parse(&exempt).unwrap().to_proto().tax.unwrap().amount, "0.00");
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
    fn signed_credit_notes_preserve_supplier_vat_only_at_a_supported_midpoint() {
        let credit = |base: &str, tax: &str, gross: &str| {
            FULL_CREDIT_NOTE
                .replace(">10.00<", &format!(">{base}<"))
                .replace(">2.30<", &format!(">{tax}<"))
                .replace(">12.30<", &format!(">{gross}<"))
        };
        let negative = credit("-1.50", "-0.34", "-1.84")
            .replace(">1</cbc:CreditedQuantity>", ">-1</cbc:CreditedQuantity>")
            .replace(">-1.50</cbc:PriceAmount>", ">1.50</cbc:PriceAmount>");
        let parsed = parse(&negative).unwrap();
        let invoice = parsed.to_proto();
        assert_eq!(invoice.kind(), api::ReceivedKind::CreditNote);
        assert_eq!(invoice.tax.unwrap().amount, "-0.34");
        assert_eq!(invoice.gross.unwrap().amount, "-1.84");
        assert_eq!(invoice.payable.unwrap().amount, "-1.84");
        assert_eq!(parsed.vat_differences.len(), 1);
        let warning = parsed.vat_differences[0].to_proto();
        assert_eq!(warning.declared.unwrap().amount, "-0.34");
        assert_eq!(warning.calculated.unwrap().amount, "-0.35");
        assert_eq!(warning.difference.unwrap().amount, "0.01");
        assert!(parse(&credit("1.50", "0.35", "1.85")).unwrap().vat_differences.is_empty());

        // All of these declared totals balance. The discrepancy itself must
        // qualify, even when it is only a single cent.
        for invalid in [
            credit("1.51", "0.34", "1.85"),
            credit("0.50", "0.11", "0.61"),
            credit("1.50", "0.33", "1.83"),
            credit("1.50", "-0.34", "1.16"),
            credit("1.50", "0.34", "1.84").replace("EUR", "JPY"),
            credit("1.50", "0.01", "1.51").replace(">S<", ">Z<").replace(">23<", ">0<"),
        ] {
            assert!(parse(&invalid).unwrap().blocked());
        }
        let tiny = credit("0.10", "0.00", "0.10").replace(">23<", ">5<");
        let warning = parse(&tiny).unwrap().vat_differences[0].to_proto();
        assert_eq!(warning.difference.unwrap().amount, "-0.01");
    }

    #[test]
    fn midpoint_warnings_are_per_group_and_do_not_weaken_declared_totals() {
        let xml = EXPECTED
            .replace(">150.00<", ">2.00<")
            .replace(">120.00<", ">1.50<")
            .replace(">12.00<", ">0.15<")
            .replace(">30.00<", ">0.50<")
            .replace(">184.50<", ">2.46<")
            .replacen(">34.50<", ">0.46<", 1)
            .replace(">34.50<", ">0.34<")
            .replace(">2.00</cbc:TaxableAmount>", ">1.50</cbc:TaxableAmount>")
            .replace("</cac:TaxSubtotal>", r#"</cac:TaxSubtotal>
    <cac:TaxSubtotal>
      <cbc:TaxableAmount currencyID="EUR">0.50</cbc:TaxableAmount>
      <cbc:TaxAmount currencyID="EUR">0.12</cbc:TaxAmount>
      <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>25</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory>
    </cac:TaxSubtotal>"#);
        let (first, last) = xml.rsplit_once(">23</cbc:Percent>").unwrap();
        let xml = format!("{first}>25</cbc:Percent>{last}");
        let parsed = parse(&xml).unwrap();
        assert_eq!(parsed.vat_differences.len(), 2);
        assert_eq!(parsed.to_proto().tax.unwrap().amount, "0.46");
        assert_eq!(parsed.to_proto().gross.unwrap().amount, "2.46");
        for (warning, rate, base, declared, calculated) in [
            (&parsed.vat_differences[0], "23", "1.50", "0.34", "0.35"),
            (&parsed.vat_differences[1], "25", "0.50", "0.12", "0.13"),
        ] {
            let warning = warning.to_proto();
            assert_eq!(warning.category, "S");
            assert_eq!(warning.rate, rate);
            assert_eq!(warning.taxable.unwrap().amount, base);
            assert_eq!(warning.declared.unwrap().amount, declared);
            assert_eq!(warning.calculated.unwrap().amount, calculated);
            assert_eq!(warning.difference.unwrap().amount, "-0.01");
        }
        for (field, wrong) in [
            (">1.50</cbc:TaxableAmount>", ">1.49</cbc:TaxableAmount>"),
            (">0.46</cbc:TaxAmount>", ">0.48</cbc:TaxAmount>"),
            (">2.46</cbc:TaxInclusiveAmount>", ">2.48</cbc:TaxInclusiveAmount>"),
            (">2.46</cbc:PayableAmount>", ">2.48</cbc:PayableAmount>"),
        ] {
            assert!(parse(&xml.replace(field, wrong)).unwrap().blocked(), "{field}");
        }
    }

    #[test]
    fn checks_signed_vat_midpoints_and_rejects_lost_precision() {
        let eur = |amount| money_from_decimal(amount, "EUR").unwrap();
        let vat = Vat {
            category: VatCategory::Standard,
            rate: Some(Decimal::new(23, 0)),
        };
        for sign in [1, -1] {
            let base = eur(Decimal::new(sign * 150, 2));
            let away = eur(Decimal::new(sign * 35, 2));
            let even = eur(Decimal::new(sign * 34, 2));
            assert!(matches!(vat.tax(base, away, Direction::Incoming).unwrap(), Tax::Exact));
            let Tax::Midpoint(warning) = vat.tax(base, even, Direction::Incoming).unwrap() else {
                panic!("expected a signed VAT warning");
            };
            assert_eq!(warning.declared.0, even);
            assert_eq!(warning.calculated.0, away);
            assert_eq!(warning.difference.0, eur(Decimal::new(-sign, 2)));
            for wrong in [-even, eur(Decimal::new(sign * 33, 2))] {
                assert!(matches!(vat.tax(base, wrong, Direction::Incoming).unwrap(), Tax::Mismatch(_)));
            }
            assert!(matches!(vat.tax(base, even, Direction::Outgoing).unwrap(), Tax::Mismatch(_)));
        }
        let max = eur(Decimal::MAX);
        assert!(add(max, eur(Decimal::new(1, 2))).is_err());
        assert!(add(-max, -max).is_err());
        assert!(vat.exact_tax(max).is_err());
    }
}
