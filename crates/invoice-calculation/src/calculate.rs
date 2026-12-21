use num_bigint::BigInt;
use rust_decimal::Decimal;

use crate::exact::{Exact, amount, hundredths, round};
use crate::{
    Adjustment, Draft, DraftAdjustment, DraftLine, Exemption, Field, Invoice, Line, Place, Problem, ProblemKind,
    Section, Totals, Values, VatCategory, VatPart,
};

const EURO: &str = "EUR";
const SLOVAKIA: &str = "SK";

/// Checks the draft and computes its amounts. The order of the checks decides
/// which problem is reported first.
pub fn calculate(draft: &Draft) -> Result<Invoice, Problem> {
    let header = trimmed(&draft.header);
    let seller = trimmed(&draft.seller);
    let buyer = trimmed(&draft.buyer);
    let references = draft.references.iter().map(trimmed).collect::<Vec<_>>();
    let payments = draft.payments.iter().map(trimmed).collect::<Vec<_>>();
    check(&header, Place::Header)?;
    let foreign = text(&header, Field::CurrencyCode) != EURO;
    if foreign == text(&header, Field::VatTotalInEur).is_empty() {
        return Err(Problem::new(ProblemKind::VatInEur).at(Place::Header, Field::VatTotalInEur).rule("BT-111"));
    }
    let vat_in_eur = foreign.then(|| cents(&header, Field::VatTotalInEur, Place::Header)).transpose()?;
    if text(&header, Field::OrderReference).is_empty() && text(&header, Field::BuyerReference).is_empty() {
        return Err(Problem::new(ProblemKind::NoReference).at(Place::Header, Field::BuyerReference));
    }
    let delivered = text(&header, Field::DeliveryDate);
    if !delivered.is_empty()
        && delivered != text(&header, Field::IssueDate)
        && text(&header, Field::TaxPointDate).is_empty()
    {
        return Err(Problem::new(ProblemKind::NoTaxPointDate).at(Place::Header, Field::TaxPointDate).rule("BT-7"));
    }
    check_party(&seller, Place::Seller)?;
    check_party(&buyer, Place::Buyer)?;
    for (index, reference) in references.iter().enumerate() {
        check(reference, Place::Reference(index))?;
    }
    for (index, payment) in payments.iter().enumerate() {
        check_payment(payment, Place::Payment(index))?;
    }

    if draft.lines.is_empty() {
        return Err(Problem::new(ProblemKind::NoLines));
    }
    let mut vat = VatGroups::default();
    let mut line_total = BigInt::ZERO;
    let mut lines = Vec::with_capacity(draft.lines.len());
    for (index, line) in draft.lines.iter().enumerate() {
        let (line, net) = calculate_line(line, index)?;
        vat.add(&line.values, &net, Place::Line(index))?;
        line_total += net;
        lines.push(line);
    }
    let (mut allowances, mut charges) = (BigInt::ZERO, BigInt::ZERO);
    let mut adjustments = Vec::with_capacity(draft.adjustments.len());
    for (index, adjustment) in draft.adjustments.iter().enumerate() {
        let place = Place::Adjustment(index);
        let (adjustment, value) = calculate_adjustment(adjustment, place)?;
        match adjustment.kind {
            crate::AdjustmentKind::Allowance => {
                vat.add(&adjustment.values, &-value.clone(), place)?;
                allowances += value;
            }
            crate::AdjustmentKind::Charge => {
                vat.add(&adjustment.values, &value, place)?;
                charges += value;
            }
        }
        adjustments.push(adjustment);
    }

    let identified = |party: &Values, field| !text(party, field).is_empty();
    let seller_vat = identified(&seller, Field::VatId);
    let outside = vat.has(VatCategory::OutsideScope);
    if outside && (!vat.only(VatCategory::OutsideScope) || seller_vat || identified(&buyer, Field::VatId)) {
        return Err(Problem::new(ProblemKind::Invalid).rule("BR-O-02 / BR-O-11"));
    }
    if (vat.has(VatCategory::Standard) || vat.has(VatCategory::Zero)) && !seller_vat {
        return Err(missing(Place::Seller, Field::VatId).rule("BT-31"));
    }
    if !seller_vat && !identified(&seller, Field::RegistrationId) {
        return Err(missing(Place::Seller, Field::RegistrationId).rule("BR-CO-26"));
    }
    if vat.has(VatCategory::ReverseCharge)
        && !identified(&buyer, Field::VatId)
        && !identified(&buyer, Field::RegistrationId)
    {
        return Err(missing(Place::Buyer, Field::VatId).rule("BR-AE-02"));
    }
    let (vat, tax) = vat.breakdown(draft.exemption_reason.trim())?;

    let net = &line_total + &charges - &allowances;
    let gross = &net + &tax;
    let paid = optional_cents(&header, Field::PaidAmount, Place::Header)?;
    let rounding = optional_cents(&header, Field::Rounding, Place::Header)?;
    let payable =
        &gross - paid.as_ref().unwrap_or(&BigInt::ZERO) + rounding.as_ref().unwrap_or(&BigInt::ZERO);
    if payable > BigInt::ZERO
        && text(&header, Field::DueDate).is_empty()
        && text(&header, Field::PaymentTerms).is_empty()
    {
        return Err(Problem::new(ProblemKind::NoDueDate).at(Place::Header, Field::DueDate).rule("BR-CO-25"));
    }
    Ok(Invoice {
        seller_tax_registration: (!seller_vat && !outside).then(|| text(&seller, Field::TaxId).to_owned()),
        header,
        seller,
        buyer,
        references,
        payments,
        lines,
        adjustments,
        vat,
        vat_in_eur: vat_in_eur.as_ref().map(stored).transpose()?,
        totals: Totals {
            lines: stored(&line_total)?,
            allowances: stored(&allowances)?,
            charges: stored(&charges)?,
            tax_exclusive: stored(&net)?,
            tax: stored(&tax)?,
            tax_inclusive: stored(&gross)?,
            paid: paid.as_ref().map(stored).transpose()?,
            rounding: rounding.as_ref().map(stored).transpose()?,
            payable: stored(&payable)?,
        },
    })
}

fn trimmed(values: &Values) -> Values {
    values.iter().map(|(field, value)| (*field, value.trim().to_owned())).collect()
}

fn text(values: &Values, field: Field) -> &str {
    values.get(&field).map_or("", String::as_str)
}

fn missing(place: Place, field: Field) -> Problem {
    Problem::new(ProblemKind::Missing).at(place, field)
}

fn invalid(place: Place, field: Field) -> Problem {
    Problem::new(ProblemKind::Invalid).at(place, field)
}

fn stored(cents: &BigInt) -> Result<Decimal, Problem> {
    amount(cents).ok_or(Problem::new(ProblemKind::AmountTooLarge))
}

fn exact(values: &Values, field: Field, place: Place) -> Result<Exact, Problem> {
    Exact::parse(text(values, field)).ok_or(invalid(place, field))
}

/// Only the rounding of the payable amount may be negative.
fn cents(values: &Values, field: Field, place: Place) -> Result<BigInt, Problem> {
    let value = text(values, field);
    let amount = match value.strip_prefix('-').filter(|_| field == Field::Rounding) {
        Some(value) => hundredths(value).map(|amount| -amount),
        None => hundredths(value),
    };
    amount.ok_or(invalid(place, field))
}

fn optional_cents(values: &Values, field: Field, place: Place) -> Result<Option<BigInt>, Problem> {
    (!text(values, field).is_empty()).then(|| cents(values, field, place)).transpose()
}

fn is_date(value: &str) -> bool {
    value.parse::<jiff::civil::Date>().is_ok_and(|date| date.to_string() == value)
}

fn check(values: &Values, place: Place) -> Result<(), Problem> {
    let section: Section = place.section();
    for &field in section.fields() {
        if section.requires(field) && text(values, field).is_empty() {
            return Err(missing(place, field));
        }
    }
    for &field in section.fields() {
        let value = text(values, field);
        if !value.is_empty()
            && (field.is_date() && !is_date(value) || field.codes().is_some_and(|codes| !codes.contains(value)))
        {
            return Err(invalid(place, field));
        }
    }
    Ok(())
}

fn check_party(party: &Values, place: Place) -> Result<(), Problem> {
    let digits = |value: &str, count| value.len() == count && value.bytes().all(|byte| byte.is_ascii_digit());
    check(party, place)?;
    if text(party, Field::Country) != SLOVAKIA {
        return Err(Problem::new(ProblemKind::NotDomestic).at(place, Field::Country));
    }
    if !digits(text(party, Field::TaxId), 10) {
        return Err(invalid(place, Field::TaxId));
    }
    let registration = text(party, Field::RegistrationId);
    if !registration.is_empty() && !digits(registration, 8) {
        return Err(invalid(place, Field::RegistrationId));
    }
    let vat = text(party, Field::VatId);
    if !vat.is_empty() && !vat.strip_prefix(SLOVAKIA).is_some_and(|number| digits(number, 10)) {
        return Err(invalid(place, Field::VatId));
    }
    Ok(())
}

fn check_payment(payment: &Values, place: Place) -> Result<(), Problem> {
    check(payment, place)?;
    let means = text(payment, Field::PaymentMeans);
    if matches!(means, "49" | "59") && text(payment, Field::MandateReference).is_empty() {
        return Err(missing(place, Field::MandateReference).rule("BT-89 (R061)"));
    }
    if (matches!(means, "30" | "58") || !text(payment, Field::PaymentProviderId).is_empty())
        && text(payment, Field::Iban).is_empty()
    {
        return Err(missing(place, Field::Iban).rule("BT-84"));
    }
    Ok(())
}

fn calculate_adjustment(draft: &DraftAdjustment, place: Place) -> Result<(Adjustment, BigInt), Problem> {
    let values = trimmed(&draft.values);
    check(&values, place)?;
    let code = text(&values, Field::ReasonCode);
    if text(&values, Field::Reason).is_empty() && code.is_empty() {
        return Err(missing(place, Field::Reason));
    }
    if !code.is_empty() && !draft.kind.reason_codes().contains(code) {
        return Err(invalid(place, Field::ReasonCode));
    }
    let value = cents(&values, Field::Amount, place)?;
    let base = optional_cents(&values, Field::BaseAmount, place)?;
    match (&base, text(&values, Field::Percentage).is_empty()) {
        (None, true) => {}
        (Some(_), true) => return Err(missing(place, Field::Percentage).rule("R041 / R042")),
        (None, false) => return Err(missing(place, Field::BaseAmount).rule("R041 / R042")),
        (Some(base), false) => {
            let percent = exact(&values, Field::Percentage, place)?;
            if round(base * percent.units, percent.scale * 100) != value {
                return Err(invalid(place, Field::Amount).rule("R040"));
            }
        }
    }
    let adjustment = Adjustment {
        kind: draft.kind,
        values,
        amount: stored(&value)?,
        base: base.as_ref().map(stored).transpose()?,
    };
    Ok((adjustment, value))
}

fn calculate_line(draft: &DraftLine, index: usize) -> Result<(Line, BigInt), Problem> {
    let place = Place::Line(index);
    let values = trimmed(&draft.values);
    check(&values, place)?;
    let mut net = line_product(&values, place)?;
    let mut adjustments = Vec::with_capacity(draft.adjustments.len());
    for (position, adjustment) in draft.adjustments.iter().enumerate() {
        let place = Place::LineAdjustment { line: index, index: position };
        let (adjustment, value) = calculate_adjustment(adjustment, place)?;
        match adjustment.kind {
            crate::AdjustmentKind::Allowance => net -= value,
            crate::AdjustmentKind::Charge => net += value,
        }
        adjustments.push(adjustment);
    }
    if net < BigInt::ZERO {
        return Err(Problem { place: Some(place), ..Problem::new(ProblemKind::Invalid) }.rule("BT-131"));
    }
    Ok((Line { values, adjustments, amount: stored(&net)? }, net))
}

/// Quantity times price. The unit price already includes the price discount.
fn line_product(line: &Values, place: Place) -> Result<BigInt, Problem> {
    let quantity = exact(line, Field::Quantity, place)?;
    let price = exact(line, Field::UnitPrice, place)?;
    let base = if text(line, Field::BaseQuantity).is_empty() {
        Exact { units: 1.into(), scale: 1.into() }
    } else {
        exact(line, Field::BaseQuantity, place)?
    };
    if quantity.is_zero() {
        return Err(invalid(place, Field::Quantity));
    }
    if base.is_zero() {
        return Err(invalid(place, Field::BaseQuantity));
    }
    let discounted = !text(line, Field::PriceDiscount).is_empty();
    let has_gross = !text(line, Field::GrossPrice).is_empty();
    if discounted || has_gross {
        let discount = exact(line, Field::PriceDiscount, place)?;
        if has_gross {
            let gross = exact(line, Field::GrossPrice, place)?;
            if gross.units * &price.scale * &discount.scale
                != (&price.units * &discount.scale + &discount.units * &price.scale) * gross.scale
            {
                return Err(invalid(place, Field::GrossPrice).rule("R046"));
            }
        }
    }
    Ok(round(
        quantity.units * price.units * base.scale * 100,
        quantity.scale * price.scale * base.units,
    ))
}

struct VatGroup {
    category: VatCategory,
    rate: Option<Decimal>,
    base: BigInt,
}

/// In the order their first items appear on the invoice.
#[derive(Default)]
struct VatGroups(Vec<VatGroup>);

impl VatGroups {
    fn add(&mut self, item: &Values, value: &BigInt, place: Place) -> Result<(), Problem> {
        let entered = text(item, Field::VatRate);
        let category = VatCategory::parse(text(item, Field::VatCategory));
        let rate = if category == Some(VatCategory::OutsideScope) && entered.is_empty() {
            None
        } else if category == Some(VatCategory::OutsideScope) {
            return Err(Problem::new(ProblemKind::VatRate).at(place, Field::VatRate));
        } else {
            exact(item, Field::VatRate, place)?;
            let rate = Decimal::from_str_exact(entered).map_err(|_| invalid(place, Field::VatRate))?;
            Some(rate.normalize())
        };
        // The other categories never appear on a domestic invoice.
        let category = category
            .filter(|category| {
                use VatCategory::*;
                matches!(category, Standard | Zero | Exempt | ReverseCharge | OutsideScope)
            })
            .ok_or(Problem::new(ProblemKind::VatRate).at(place, Field::VatCategory))?;
        if !category.accepts_rate(rate) {
            return Err(Problem::new(ProblemKind::VatRate).at(place, Field::VatRate));
        }
        match self.0.iter_mut().find(|group| group.category == category && group.rate == rate) {
            Some(group) => group.base += value,
            None => self.0.push(VatGroup { category, rate, base: value.clone() }),
        }
        Ok(())
    }

    fn has(&self, category: VatCategory) -> bool {
        self.0.iter().any(|group| group.category == category)
    }

    fn only(&self, category: VatCategory) -> bool {
        self.0.iter().all(|group| group.category == category)
    }

    /// Rounds the tax of each group once.
    fn breakdown(self, exemption_reason: &str) -> Result<(Vec<VatPart>, BigInt), Problem> {
        let mut total = BigInt::ZERO;
        let mut parts = Vec::with_capacity(self.0.len());
        for VatGroup { category, rate, base } in self.0 {
            if base < BigInt::ZERO {
                return Err(Problem::new(ProblemKind::Invalid).rule("BT-116"));
            }
            let taxable = stored(&base)?;
            let percent = rate.unwrap_or_default();
            let tax = round(base * percent.mantissa(), BigInt::from(10).pow(percent.scale()) * 100);
            let exemption = match category {
                VatCategory::ReverseCharge => {
                    Some(Exemption { reason: "prenesenie daňovej povinnosti".into(), code: Some("VATEX-EU-AE") })
                }
                VatCategory::OutsideScope => {
                    Some(Exemption { reason: "Nie je predmetom DPH".into(), code: Some("VATEX-EU-O") })
                }
                VatCategory::Exempt if exemption_reason.is_empty() => {
                    return Err(Problem::new(ProblemKind::Missing).rule("BT-120"));
                }
                VatCategory::Exempt => Some(Exemption { reason: exemption_reason.to_owned(), code: None }),
                _ => None,
            };
            parts.push(VatPart { category, rate, taxable, tax: stored(&tax)?, exemption });
            total += tax;
        }
        Ok((parts, total))
    }
}
