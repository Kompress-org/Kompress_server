use common::iso_money::{IsoMoney, can_pad_to_currency, money_text};
use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive};
use rust_decimal::Decimal;
use tonic::Status;

use super::format::{Issue, Severity};
use crate::modules::xml::invalid_document;

pub(super) struct Pricing {
    pub unit_price: IsoMoney,
    pub base_quantity: Decimal,
    pub gross_price: Option<IsoMoney>,
    pub price_discount: Option<IsoMoney>,
    pub adjustments: Vec<Adjustment>,
}

pub(super) enum AdjustmentKind {
    Allowance,
    Charge,
}

pub(super) struct Adjustment {
    pub kind: AdjustmentKind,
    pub amount: IsoMoney,
    pub base: Option<IsoMoney>,
    pub percentage: Option<Decimal>,
}

impl Adjustment {
    pub(super) fn signed(&self) -> IsoMoney {
        match self.kind {
            AdjustmentKind::Allowance => -self.amount,
            AdjustmentKind::Charge => self.amount,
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
// first would lose precision on e.g. a price per three units.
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
}

#[derive(Default)]
pub(super) struct Validator {
    pub issues: Vec<Issue>,
}

impl Validator {
    pub(super) fn check(
        &mut self,
        path: impl Into<String>,
        declared: IsoMoney,
        calculated: IsoMoney,
    ) -> Result<(), Status> {
        if declared != calculated {
            let difference = add(declared, -calculated)?;
            if !can_pad_to_currency(&calculated) || !can_pad_to_currency(&difference) {
                return Err(invalid_document(
                    "invoice difference exceeds currency precision",
                ));
            }
            let currency = declared.currency().iso_alpha_code;
            let label = |value: &IsoMoney| format!("{} {currency}", money_text(value));
            self.issues.push(Issue {
                severity: Severity::Error,
                path: path.into(),
                message: crate::i18n::text_args(
                    "server-invoice-calculation",
                    &[
                        ("declared", label(&declared)),
                        ("calculated", label(&calculated)),
                        ("difference", label(&difference)),
                    ],
                ),
            });
        }
        Ok(())
    }

    pub(super) fn adjustments(
        &mut self,
        items: &[Adjustment],
        prefix: &str,
        zero: IsoMoney,
    ) -> Result<(IsoMoney, IsoMoney), Status> {
        let mut allowances = zero;
        let mut charges = zero;
        for (index, item) in items.iter().enumerate() {
            if let (Some(base), Some(percentage)) = (item.base, item.percentage) {
                let product = Product::new(base, percentage, Decimal::ONE_HUNDRED);
                let calculated = IsoMoney::from_decimal(product.rounded()?, zero.currency());
                self.check(
                    format!("{prefix}cac:AllowanceCharge[{}]/cbc:Amount", index + 1),
                    item.amount,
                    calculated,
                )?;
            }
            match item.kind {
                AdjustmentKind::Allowance => allowances = add(allowances, item.amount)?,
                AdjustmentKind::Charge => charges = add(charges, item.amount)?,
            }
        }
        Ok((allowances, charges))
    }

    pub(super) fn line(
        &mut self,
        path: &str,
        price: &Pricing,
        quantity: Decimal,
        declared: IsoMoney,
    ) -> Result<(), Status> {
        // The price-level discount is already reflected in PriceAmount (R046).
        if let (Some(gross), Some(discount)) = (price.gross_price, price.price_discount) {
            self.check(
                format!("{path}cac:Price/cbc:PriceAmount"),
                price.unit_price,
                add(gross, -discount)?,
            )?;
        }
        let zero = IsoMoney::from_decimal(Decimal::ZERO, declared.currency());
        let (allowances, charges) = self.adjustments(&price.adjustments, path, zero)?;
        // BIS §10.2.2 rounds the product separately before line adjustments.
        if price.base_quantity <= Decimal::ZERO {
            return Err(invalid_document("BaseQuantity must be positive"));
        }
        let product = Product::new(price.unit_price, quantity, price.base_quantity);
        let adjustment = add(charges, -allowances)?;
        let calculated = add(
            IsoMoney::from_decimal(product.rounded()?, declared.currency()),
            adjustment,
        )?;
        self.check(
            format!("{path}cbc:LineExtensionAmount"),
            declared,
            calculated,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precise_ratios_round_and_detect_overflow() {
        let eur = |amount| common::iso_money::money_from_decimal(amount, "EUR").unwrap();
        let thirds = Product::new(eur(Decimal::ONE), Decimal::ONE, Decimal::new(3, 0));
        assert_eq!(thirds.rounded().unwrap(), Decimal::new(33, 2));
        let exact = Product::new(eur(Decimal::new(12, 0)), Decimal::MAX, Decimal::MAX);
        assert_eq!(exact.rounded().unwrap(), Decimal::new(12, 0));
        let large = Product::new(eur(Decimal::MAX), Decimal::MAX, Decimal::ONE);
        assert!(large.rounded().is_err());
    }
}
