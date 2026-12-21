//! Shared calculations for Peppol invoice and credit note XML. The snapshot
//! captures the inputs and findings so opening a review never reruns a rule.

use common::iso_money::{
    IsoMoney, can_pad_to_currency, format_decimal, money_text, money_to_proto,
};
use common::proto::kompress::einvoicing as api;
use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::format::{Issue, Severity};
use crate::digest::sha256_hex;
use crate::modules::xml::invalid_document;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Direction {
    Incoming,
    Outgoing,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Invoice,
    CreditNote,
    Correction,
}

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Amount(#[serde(with = "common::iso_money::serde")] pub IsoMoney);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Line {
    pub id: String,
    pub description: String,
    pub quantity: String,
    pub unit: String,
    pub net: Amount,
    pub vat_rate: String,
    pub pricing: Pricing,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct VatBreakdown {
    pub category: String,
    pub rate: String,
    pub taxable: Amount,
    pub tax: Amount,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Invoice {
    pub kind: Kind,
    pub number: String,
    pub issue_date: String,
    pub due_date: String,
    pub supplier: String,
    pub supplier_id: String,
    pub customer: String,
    pub customer_id: String,
    pub net: Amount,
    pub tax: Amount,
    pub gross: Amount,
    pub payable: Amount,
    pub lines: Vec<Line>,
    pub prepaid: Option<Amount>,
    pub rounding: Option<Amount>,
    pub buyer_reference: String,
    pub order_reference: String,
    pub prior_invoice_numbers: Vec<String>,
    pub vat_breakdown: Vec<VatBreakdown>,
    pub allowances: Option<Amount>,
    pub charges: Option<Amount>,
    pub vat_differences: Vec<Difference>,
    pub supplier_details: PartyDetails,
    pub customer_details: PartyDetails,
    pub payee_name: String,
    pub tax_representative: String,
    pub representative_details: Option<PartyDetails>,
    pub delivery_address: Option<Address>,
    pub payments: Vec<Payment>,
    pub adjustments: Vec<Adjustment>,
    pub discrepancies: Vec<Discrepancy>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Difference {
    pub category: String,
    pub rate: String,
    pub taxable: Amount,
    pub declared: Amount,
    pub calculated: Amount,
    pub difference: Amount,
}

impl Difference {
    pub fn to_proto(&self) -> api::ReceivedVatDifference {
        api::ReceivedVatDifference {
            category: self.category.clone(),
            rate: self.rate.clone(),
            taxable: Some(money_to_proto(&self.taxable.0)),
            declared: Some(money_to_proto(&self.declared.0)),
            calculated: Some(money_to_proto(&self.calculated.0)),
            difference: Some(money_to_proto(&self.difference.0)),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PartyDetails {
    pub vat_ids: Vec<String>,
    pub address: Option<Address>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Address {
    pub street: String,
    pub additional_street: String,
    pub lines: Vec<String>,
    pub city: String,
    pub postal_zone: String,
    pub subdivision: String,
    pub country: String,
}

impl Address {
    fn to_proto(&self) -> api::ReceivedAddress {
        api::ReceivedAddress {
            street: self.street.clone(),
            additional_street: self.additional_street.clone(),
            lines: self.lines.clone(),
            city: self.city.clone(),
            postal_zone: self.postal_zone.clone(),
            subdivision: self.subdivision.clone(),
            country: self.country.clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Payment {
    pub code: String,
    pub account_id: String,
    pub account_name: String,
    pub reference: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pricing {
    pub unit_price: Amount,
    #[serde(with = "common::decimal::serde")]
    pub base_quantity: Decimal,
    pub vat_category: String,
    pub gross_price: Option<Amount>,
    pub price_discount: Option<Amount>,
    pub adjustments: Vec<Adjustment>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum AdjustmentKind {
    Allowance,
    Charge,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Adjustment {
    pub kind: AdjustmentKind,
    pub amount: Amount,
    pub base: Option<Amount>,
    pub percentage: Option<Decimal>,
    pub reason: String,
    pub reason_code: String,
    pub vat_category: String,
    pub vat_rate: String,
}

impl Adjustment {
    pub(super) fn signed(&self) -> IsoMoney {
        match self.kind {
            AdjustmentKind::Allowance => -self.amount.0,
            AdjustmentKind::Charge => self.amount.0,
        }
    }

    fn to_proto(&self) -> api::ReceivedAdjustment {
        api::ReceivedAdjustment {
            kind: match self.kind {
                AdjustmentKind::Allowance => api::AdjustmentKind::Allowance,
                AdjustmentKind::Charge => api::AdjustmentKind::Charge,
            }
            .into(),
            amount: Some(money_to_proto(&self.amount.0)),
            base: self.base.as_ref().map(|value| money_to_proto(&value.0)),
            percentage: self
                .percentage
                .as_ref()
                .map(format_decimal)
                .unwrap_or_default(),
            reason: self.reason.clone(),
            reason_code: self.reason_code.clone(),
            vat_category: self.vat_category.clone(),
            vat_rate: self.vat_rate.clone(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Rule {
    Price,
    Adjustment,
    LineNet,
    LineTotal,
    AllowanceTotal,
    ChargeTotal,
    Net,
    VatTaxable,
    VatTax,
    VatTotal,
    Gross,
    Payable,
}

impl Rule {
    fn to_proto(self) -> api::InvoiceRule {
        match self {
            Self::Price => api::InvoiceRule::Price,
            Self::Adjustment => api::InvoiceRule::Adjustment,
            Self::LineNet => api::InvoiceRule::LineNet,
            Self::LineTotal => api::InvoiceRule::LineTotal,
            Self::AllowanceTotal => api::InvoiceRule::AllowanceTotal,
            Self::ChargeTotal => api::InvoiceRule::ChargeTotal,
            Self::Net => api::InvoiceRule::Net,
            Self::VatTaxable => api::InvoiceRule::VatTaxable,
            Self::VatTax => api::InvoiceRule::VatTax,
            Self::VatTotal => api::InvoiceRule::VatTotal,
            Self::Gross => api::InvoiceRule::Gross,
            Self::Payable => api::InvoiceRule::Payable,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Impact {
    Warning,
    Block,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Discrepancy {
    rule: Rule,
    impact: Impact,
    path: String,
    line_id: String,
    declared: Amount,
    calculated: Amount,
    difference: Amount,
}

impl Discrepancy {
    pub(super) fn to_proto(&self) -> api::ReceivedDiscrepancy {
        api::ReceivedDiscrepancy {
            rule: self.rule.to_proto().into(),
            severity: match self.impact {
                Impact::Block => api::Severity::Error,
                Impact::Warning => api::Severity::Warning,
            }
            .into(),
            path: self.path.clone(),
            line_id: self.line_id.clone(),
            declared: Some(money_to_proto(&self.declared.0)),
            calculated: Some(money_to_proto(&self.calculated.0)),
            difference: Some(money_to_proto(&self.difference.0)),
        }
    }

    pub(super) fn outgoing_issue(self) -> Issue {
        let currency = self.declared.0.currency().iso_alpha_code;
        let label = |value: &Amount| format!("{} {currency}", money_text(&value.0));
        Issue {
            severity: Severity::Error,
            path: self.path,
            message: crate::i18n::text_args(
                "server-invoice-calculation",
                &[
                    ("declared", label(&self.declared)),
                    ("calculated", label(&self.calculated)),
                    ("difference", label(&self.difference)),
                ],
            ),
        }
    }
}

impl Invoice {
    /// The duplicate key stays independent of protobuf numbering, receiving
    /// channel, snapshot format and future changes to the review fields.
    pub(super) fn identity(&self) -> Result<String, Status> {
        let key = serde_json::to_vec(&(
            self.supplier_id.to_ascii_lowercase(),
            // A correction has its own invoice number. It cannot reserve a
            // second copy of the same supplier invoice under a different kind.
            match self.kind {
                Kind::Correction => Kind::Invoice,
                kind => kind,
            },
            self.number.trim(),
            &self.issue_date,
        ))
        .map_err(crate::error::internal)?;
        Ok(sha256_hex(&key))
    }

    // Validate the links and signed amounts in the frozen evidence without
    // running today's parser or replacing any historical VAT decision.
    fn consistent_differences(&self) -> bool {
        let mut breakdown = self.vat_breakdown.iter();
        let currency = self.gross.0.currency();
        self.vat_differences.iter().all(|warning| {
            let Some(group) = breakdown.find(|vat| {
                vat.category == warning.category && vat.rate == warning.rate
            }) else {
                return false;
            };
            warning.taxable.0 == group.taxable.0
                && warning.declared.0 == group.tax.0
                && warning.taxable.0.currency() == currency
                && warning.declared.0.currency() == currency
                && warning.calculated.0.currency() == currency
                && warning.difference.0.currency() == currency
                && !warning.difference.0.amount().is_zero()
                && warning.declared.0.amount().checked_sub(*warning.calculated.0.amount())
                    == Some(*warning.difference.0.amount())
        })
    }

    pub(super) fn blocked(&self) -> bool {
        self.discrepancies
            .iter()
            .any(|issue| matches!(issue.impact, Impact::Block))
    }

    pub(super) fn has_warnings(&self) -> bool {
        self.discrepancies
            .iter()
            .any(|issue| matches!(issue.impact, Impact::Warning))
    }

    pub(super) fn discrepancies(&self) -> Vec<api::ReceivedDiscrepancy> {
        self.discrepancies
            .iter()
            .map(Discrepancy::to_proto)
            .collect()
    }

    // Only check the integrity of the frozen results. Never reinterpret
    // old receipts with today's rounding or tolerance policy.
    pub(super) fn consistent(&self) -> bool {
        let currency = self.gross.0.currency();
        let same_currency = |value: &Amount| value.0.currency() == currency;
        let valid_adjustment = |item: &Adjustment| {
            same_currency(&item.amount)
                && item.base.as_ref().is_none_or(same_currency)
                && item.base.is_some() == item.percentage.is_some()
        };
        // Findings are stored in XML order. Match each to its captured
        // source once, without trusting display paths or rerunning the math.
        let mut prices = self.lines.iter();
        let mut lines = self.lines.iter();
        let mut adjustments = self
            .lines
            .iter()
            .flat_map(|line| {
                line.pricing
                    .adjustments
                    .iter()
                    .map(move |item| (line.id.as_str(), item))
            })
            .chain(self.adjustments.iter().map(|item| ("", item)));
        let mut seen = std::collections::HashSet::new();
        let mut line_ids = std::collections::HashSet::new();
        self.consistent_differences()
            && [&self.net, &self.tax, &self.payable].into_iter().all(same_currency)
            && [&self.prepaid, &self.rounding, &self.allowances, &self.charges]
                .into_iter().flatten().all(same_currency)
            && !self.vat_breakdown.is_empty()
            && self.vat_breakdown.iter().all(|vat| same_currency(&vat.taxable) && same_currency(&vat.tax))
            && !self.lines.is_empty()
            && self.lines.iter().all(|line| {
                let price = &line.pricing;
                !line.id.is_empty()
                    && line_ids.insert(&line.id)
                    && same_currency(&line.net)
                    && same_currency(&price.unit_price)
                    && price.base_quantity > Decimal::ZERO
                    && price.gross_price.as_ref().is_none_or(same_currency)
                    && price.price_discount.as_ref().is_none_or(same_currency)
                    && price.adjustments.iter().all(valid_adjustment)
            })
            && self.adjustments.iter().all(valid_adjustment)
            && self.discrepancies.iter().all(|finding| {
                !finding.path.is_empty()
                    && seen.insert(&finding.path)
                    && same_currency(&finding.declared)
                    && same_currency(&finding.calculated)
                    && same_currency(&finding.difference)
                    && !finding.difference.0.amount().is_zero()
                    && finding
                        .declared
                        .0
                        .amount()
                        .checked_sub(*finding.calculated.0.amount())
                        == Some(*finding.difference.0.amount())
                    && (matches!(finding.impact, Impact::Block)
                        || (matches!(finding.rule, Rule::LineNet | Rule::Adjustment)
                            && finding.difference.0.amount().abs() <= Decimal::new(2, 2)))
                    && match finding.rule {
                        Rule::LineNet => lines.any(|line| {
                            line.id == finding.line_id && line.net.0 == finding.declared.0
                        }),
                        Rule::Price => prices.any(|line| {
                            line.id == finding.line_id
                                && line.pricing.gross_price.is_some()
                                && line.pricing.unit_price.0 == finding.declared.0
                        }),
                        Rule::Adjustment => adjustments.any(|(id, item)| {
                            id == finding.line_id.as_str()
                                && item.percentage.is_some()
                                && item.amount.0 == finding.declared.0
                        }),
                        _ => finding.line_id.is_empty(),
                    }
            })
    }

    pub(super) fn to_proto(&self) -> api::ReceivedInvoice {
        let optional =
            |value: &Option<Amount>| value.as_ref().map(|value| money_to_proto(&value.0));
        api::ReceivedInvoice {
            kind: match self.kind {
                Kind::Invoice => api::ReceivedKind::Invoice,
                Kind::CreditNote => api::ReceivedKind::CreditNote,
                Kind::Correction => api::ReceivedKind::Correction,
            }
            .into(),
            number: self.number.clone(),
            issue_date: self.issue_date.clone(),
            due_date: self.due_date.clone(),
            supplier: self.supplier.clone(),
            supplier_id: self.supplier_id.clone(),
            customer: self.customer.clone(),
            customer_id: self.customer_id.clone(),
            currency: self.gross.0.currency().iso_alpha_code.into(),
            net: Some(money_to_proto(&self.net.0)),
            tax: Some(money_to_proto(&self.tax.0)),
            gross: Some(money_to_proto(&self.gross.0)),
            payable: Some(money_to_proto(&self.payable.0)),
            lines: self
                .lines
                .iter()
                .map(|line| api::ReceivedLine {
                    id: line.id.clone(),
                    description: line.description.clone(),
                    quantity: line.quantity.clone(),
                    unit: line.unit.clone(),
                    net: Some(money_to_proto(&line.net.0)),
                    vat_rate: line.vat_rate.clone(),
                    unit_price: Some(money_to_proto(&line.pricing.unit_price.0)),
                    base_quantity: format_decimal(&line.pricing.base_quantity),
                    vat_category: line.pricing.vat_category.clone(),
                    gross_price: optional(&line.pricing.gross_price),
                    price_discount: optional(&line.pricing.price_discount),
                    adjustments: line.pricing.adjustments.iter().map(Adjustment::to_proto).collect(),
                })
                .collect(),
            prepaid: optional(&self.prepaid),
            rounding: optional(&self.rounding),
            buyer_reference: self.buyer_reference.clone(),
            order_reference: self.order_reference.clone(),
            prior_invoice_numbers: self.prior_invoice_numbers.clone(),
            vat_breakdown: self
                .vat_breakdown
                .iter()
                .map(|vat| api::ReceivedVat {
                    category: vat.category.clone(),
                    rate: vat.rate.clone(),
                    taxable: Some(money_to_proto(&vat.taxable.0)),
                    tax: Some(money_to_proto(&vat.tax.0)),
                })
                .collect(),
            allowances: optional(&self.allowances),
            charges: optional(&self.charges),
            supplier_vat_ids: self.supplier_details.vat_ids.clone(),
            customer_vat_ids: self.customer_details.vat_ids.clone(),
            supplier_address: self.supplier_details.address.as_ref().map(Address::to_proto),
            customer_address: self.customer_details.address.as_ref().map(Address::to_proto),
            payee_name: self.payee_name.clone(),
            tax_representative: self.tax_representative.clone(),
            representative_vat_ids: self.representative_details.as_ref()
                .map(|details| details.vat_ids.clone()).unwrap_or_default(),
            representative_address: self.representative_details.as_ref()
                .and_then(|details| details.address.as_ref()).map(Address::to_proto),
            delivery_address: self.delivery_address.as_ref().map(Address::to_proto),
            payments: self.payments.iter().map(|payment| api::ReceivedPayment {
                code: payment.code.clone(),
                account_id: payment.account_id.clone(),
                account_name: payment.account_name.clone(),
                reference: payment.reference.clone(),
            }).collect(),
            adjustments: self.adjustments.iter().map(Adjustment::to_proto).collect(),
        }
    }
}

// Decimal can reduce scale to fit a sum. Reject that case as well as overflow.
pub(super) fn add(left: IsoMoney, right: IsoMoney) -> Result<IsoMoney, Status> {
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

// Keep (amount * factor / base) in hundredths as an exact ratio. Dividing
// first would lose precision on e.g. a price per three units. R120 and R040
// compare to the unrounded result, even at the edge of their 0.02 tolerance.
struct Product {
    numerator: BigInt,
    denominator: BigInt,
}

impl Product {
    fn new(amount: IsoMoney, factor: Decimal, base: Decimal) -> Self {
        let price = amount.amount();
        let ten = BigInt::from(10);
        Self {
            numerator: BigInt::from(price.mantissa())
                * factor.mantissa()
                * ten.pow(2 + base.scale()),
            denominator: BigInt::from(base.mantissa()) * ten.pow(price.scale() + factor.scale()),
        }
    }

    fn rounded(&self) -> Result<Decimal, Status> {
        let mut cents = self.numerator.abs() / &self.denominator;
        if (self.numerator.abs() % &self.denominator) * 2u8 >= self.denominator {
            cents += 1;
        }
        (self.numerator.signum() * cents)
            .to_i128()
            .and_then(|value| Decimal::try_from_i128_with_scale(value, 2).ok())
            .ok_or_else(|| invalid_document("invoice calculation exceeds decimal precision"))
    }

    fn within_tolerance(&self, stated: IsoMoney) -> bool {
        let amount = stated.amount();
        let scale = BigInt::from(10).pow(amount.scale());
        let stated_cents = BigInt::from(amount.mantissa()) * 100u8;
        (&self.numerator * &scale - stated_cents * &self.denominator).abs()
            <= &self.denominator * scale * 2u8
    }
}

pub(super) struct Validator {
    direction: Direction,
    line_id_bytes: usize,
    pub discrepancies: Vec<Discrepancy>,
}

impl Validator {
    pub(super) fn new(direction: Direction) -> Self {
        Self {
            direction,
            line_id_bytes: 0,
            discrepancies: Vec::new(),
        }
    }

    fn record(
        &mut self,
        rule: Rule,
        line: &str,
        path: String,
        declared: IsoMoney,
        calculated: IsoMoney,
        impact: Impact,
    ) -> Result<(), Status> {
        if declared != calculated {
            // A single long line ID could otherwise be copied into every
            // finding on that line before the receipt size limit is checked.
            self.line_id_bytes = self.line_id_bytes.saturating_add(line.len());
            if self.line_id_bytes > crate::modules::xml::MAX_DOCUMENT_BYTES {
                return Err(invalid_document(
                    "invoice discrepancy data exceeds the XML size limit",
                ));
            }
            let difference = add(declared, -calculated)?;
            if !can_pad_to_currency(&calculated) || !can_pad_to_currency(&difference) {
                return Err(invalid_document(
                    "invoice difference exceeds currency precision",
                ));
            }
            self.discrepancies.push(Discrepancy {
                rule,
                impact,
                path,
                line_id: line.into(),
                declared: Amount(declared),
                calculated: Amount(calculated),
                difference: Amount(difference),
            });
        }
        Ok(())
    }

    pub(super) fn check(
        &mut self,
        rule: Rule,
        path: impl Into<String>,
        declared: IsoMoney,
        calculated: IsoMoney,
    ) -> Result<(), Status> {
        self.record(rule, "", path.into(), declared, calculated, Impact::Block)
    }

    fn impact(&self, product: &Product, stated: IsoMoney) -> Impact {
        if self.direction == Direction::Incoming && product.within_tolerance(stated) {
            Impact::Warning
        } else {
            Impact::Block
        }
    }

    pub(super) fn adjustments(
        &mut self,
        items: &[Adjustment],
        line: &str,
        prefix: &str,
        zero: IsoMoney,
    ) -> Result<(IsoMoney, IsoMoney), Status> {
        let mut allowances = zero;
        let mut charges = zero;
        for (index, item) in items.iter().enumerate() {
            if let (Some(base), Some(percentage)) = (&item.base, item.percentage) {
                let product = Product::new(base.0, percentage, Decimal::ONE_HUNDRED);
                let calculated = IsoMoney::from_decimal(product.rounded()?, zero.currency());
                self.record(
                    Rule::Adjustment,
                    line,
                    format!("{prefix}cac:AllowanceCharge[{}]/cbc:Amount", index + 1),
                    item.amount.0,
                    calculated,
                    self.impact(&product, item.amount.0),
                )?;
            }
            match item.kind {
                AdjustmentKind::Allowance => allowances = add(allowances, item.amount.0)?,
                AdjustmentKind::Charge => charges = add(charges, item.amount.0)?,
            }
        }
        Ok((allowances, charges))
    }

    pub(super) fn line(
        &mut self,
        path: &str,
        line: &str,
        price: &Pricing,
        quantity: Decimal,
        declared: IsoMoney,
    ) -> Result<(), Status> {
        // The price-level discount is already reflected in PriceAmount (R046).
        if let (Some(gross), Some(discount)) = (&price.gross_price, &price.price_discount) {
            self.record(
                Rule::Price,
                line,
                format!("{path}cac:Price/cbc:PriceAmount"),
                price.unit_price.0,
                add(gross.0, -discount.0)?,
                Impact::Block,
            )?;
        }
        let zero = IsoMoney::from_decimal(Decimal::ZERO, declared.currency());
        let (allowances, charges) = self.adjustments(&price.adjustments, line, path, zero)?;
        // BIS §10.2.2 rounds the product separately before line adjustments.
        if price.base_quantity <= Decimal::ZERO {
            return Err(invalid_document("BaseQuantity must be positive"));
        }
        let product = Product::new(price.unit_price.0, quantity, price.base_quantity);
        let adjustment = add(charges, -allowances)?;
        let calculated = add(
            IsoMoney::from_decimal(product.rounded()?, declared.currency()),
            adjustment,
        )?;
        self.record(
            Rule::LineNet,
            line,
            format!("{path}cbc:LineExtensionAmount"),
            declared,
            calculated,
            self.impact(&product, add(declared, -adjustment)?),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::incoming_invoice;
    use super::super::tests::database::FULL_INVOICE;
    use super::*;

    #[test]
    fn frozen_findings_must_still_point_to_their_original_amounts() {
        let xml = FULL_INVOICE
            .replace(
                ">5</cbc:MultiplierFactorNumeric>",
                ">5.01</cbc:MultiplierFactorNumeric>",
            )
            .replace(">10.00</cbc:PriceAmount>", ">10.01</cbc:PriceAmount>");
        let mut review = incoming_invoice::parse(&xml).unwrap();
        assert_eq!(review.discrepancies.len(), 2);
        assert!(review.consistent());
        review.discrepancies[0].line_id = "2".into();
        assert!(!review.consistent());
        review.discrepancies[0].line_id = "1".into();
        review.discrepancies[1].line_id = "unknown".into();
        assert!(!review.consistent());
    }

    #[test]
    fn precise_ratios_preserve_tolerance_boundaries_and_detect_overflow() {
        let eur = |amount| common::iso_money::money_from_decimal(amount, "EUR").unwrap();
        let thirds = Product::new(eur(Decimal::ONE), Decimal::ONE, Decimal::new(3, 0));
        assert_eq!(thirds.rounded().unwrap(), Decimal::new(33, 2));
        assert!(thirds.within_tolerance(eur(Decimal::new(35, 2))));
        assert!(!thirds.within_tolerance(eur(Decimal::new(31, 2))));
        let exact = Product::new(eur(Decimal::new(12, 0)), Decimal::MAX, Decimal::MAX);
        assert_eq!(exact.rounded().unwrap(), Decimal::new(12, 0));
        let large = Product::new(eur(Decimal::MAX), Decimal::MAX, Decimal::ONE);
        assert!(large.rounded().is_err());
    }
}
