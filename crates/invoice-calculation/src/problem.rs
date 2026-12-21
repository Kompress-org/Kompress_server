use crate::{Field, Section};

/// Where on the invoice a problem is. Entries are counted from zero.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Place {
    Header,
    Seller,
    Buyer,
    Reference(usize),
    Payment(usize),
    Line(usize),
    Adjustment(usize),
    LineAdjustment { line: usize, index: usize },
}

impl Place {
    pub fn section(self) -> Section {
        match self {
            Self::Header => Section::Header,
            Self::Seller => Section::Seller,
            Self::Buyer => Section::Buyer,
            Self::Reference(_) => Section::Reference,
            Self::Payment(_) => Section::Payment,
            Self::Line(_) => Section::Line,
            Self::Adjustment(_) => Section::Adjustment,
            Self::LineAdjustment { .. } => Section::LineAdjustment,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProblemKind {
    /// A value that has to be there is not.
    Missing,
    /// A value that cannot be used as it is.
    Invalid,
    /// An invoice in another currency states its VAT in EUR too, and only then.
    VatInEur,
    /// Neither a buyer reference nor an order reference.
    NoReference,
    /// Delivered on another day than issued, without a tax point date.
    NoTaxPointDate,
    /// A party outside Slovakia.
    NotDomestic,
    NoLines,
    /// The VAT rate does not fit the VAT category.
    VatRate,
    /// Something is left to pay without a due date or payment terms.
    NoDueDate,
    /// An amount too large to store.
    AmountTooLarge,
}

/// The first rule an invoice breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Problem {
    pub kind: ProblemKind,
    pub place: Option<Place>,
    pub field: Option<Field>,
    /// The published rule or business term, only for display.
    pub rule: Option<&'static str>,
}

impl Problem {
    pub fn new(kind: ProblemKind) -> Self {
        Self { kind, place: None, field: None, rule: None }
    }

    pub fn at(self, place: Place, field: Field) -> Self {
        Self { place: Some(place), field: Some(field), ..self }
    }

    pub(crate) fn rule(self, rule: &'static str) -> Self {
        Self { rule: Some(rule), ..self }
    }
}
