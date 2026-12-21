//! Amounts, VAT breakdown and totals of a domestic Slovak invoice (type 380).
//!
//! [`calculate`] takes a [`Draft`] as an operator fills it in and returns the
//! invoice with every amount computed, or the first [`Problem`] with the field
//! it is about. Nothing here knows about a database, tables or an API.

mod calculate;
mod code_list;
mod exact;
mod field;
mod problem;
mod vat_category;

use std::collections::BTreeMap;

use rust_decimal::Decimal;

pub use calculate::calculate;
pub use code_list::CodeList;
pub use field::{Field, Section};
pub use problem::{Place, Problem, ProblemKind};
pub use vat_category::VatCategory;

/// Values as they were entered. A field that is absent or blank is empty.
pub type Values = BTreeMap<Field, String>;

/// An invoice before its amounts are calculated.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Draft {
    pub header: Values,
    pub seller: Values,
    pub buyer: Values,
    pub references: Vec<Values>,
    pub payments: Vec<Values>,
    pub lines: Vec<DraftLine>,
    pub adjustments: Vec<DraftAdjustment>,
    /// Why the exempt items are exempt from VAT (BT-120).
    pub exemption_reason: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DraftLine {
    pub values: Values,
    pub adjustments: Vec<DraftAdjustment>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DraftAdjustment {
    pub kind: AdjustmentKind,
    pub values: Values,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdjustmentKind {
    Allowance,
    Charge,
}

impl AdjustmentKind {
    pub fn reason_codes(self) -> CodeList {
        match self {
            Self::Allowance => CodeList::AllowanceReason,
            Self::Charge => CodeList::ChargeReason,
        }
    }
}

/// A checked invoice. Values are trimmed; the amounts have two decimals.
#[derive(Clone, Debug, PartialEq)]
pub struct Invoice {
    pub header: Values,
    pub seller: Values,
    /// The seller's tax number, when it stands in for a missing VAT number.
    pub seller_tax_registration: Option<String>,
    pub buyer: Values,
    pub references: Vec<Values>,
    pub payments: Vec<Values>,
    pub lines: Vec<Line>,
    pub adjustments: Vec<Adjustment>,
    pub vat: Vec<VatPart>,
    /// The VAT total in EUR of an invoice in another currency.
    pub vat_in_eur: Option<Decimal>,
    pub totals: Totals,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    pub values: Values,
    pub adjustments: Vec<Adjustment>,
    pub amount: Decimal,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Adjustment {
    pub kind: AdjustmentKind,
    pub values: Values,
    pub amount: Decimal,
    pub base: Option<Decimal>,
}

/// The items sharing one VAT category and rate.
#[derive(Clone, Debug, PartialEq)]
pub struct VatPart {
    pub category: VatCategory,
    /// Without trailing zeros; none outside the scope of VAT.
    pub rate: Option<Decimal>,
    pub taxable: Decimal,
    pub tax: Decimal,
    pub exemption: Option<Exemption>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Exemption {
    pub reason: String,
    pub code: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Totals {
    pub lines: Decimal,
    pub allowances: Decimal,
    pub charges: Decimal,
    pub tax_exclusive: Decimal,
    pub tax: Decimal,
    pub tax_inclusive: Decimal,
    /// Only when the draft states it.
    pub paid: Option<Decimal>,
    pub rounding: Option<Decimal>,
    pub payable: Decimal,
}

#[cfg(test)]
mod tests;
