use rust_decimal::Decimal;

/// The VAT categories of UNCL5305 that EN 16931 invoices use.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialOrd, PartialEq)]
pub enum VatCategory {
    Standard,
    Zero,
    Exempt,
    ReverseCharge,
    OutsideScope,
    IntraCommunity,
    Export,
    Igic,
    Ipsi,
}

impl VatCategory {
    pub fn parse(code: &str) -> Option<Self> {
        Some(match code {
            "S" => Self::Standard,
            "Z" => Self::Zero,
            "E" => Self::Exempt,
            "AE" => Self::ReverseCharge,
            "O" => Self::OutsideScope,
            "K" => Self::IntraCommunity,
            "G" => Self::Export,
            "L" => Self::Igic,
            "M" => Self::Ipsi,
            _ => return None,
        })
    }

    pub fn code(self) -> &'static str {
        match self {
            Self::Standard => "S",
            Self::Zero => "Z",
            Self::Exempt => "E",
            Self::ReverseCharge => "AE",
            Self::OutsideScope => "O",
            Self::IntraCommunity => "K",
            Self::Export => "G",
            Self::Igic => "L",
            Self::Ipsi => "M",
        }
    }

    pub fn accepts_rate(self, rate: Option<Decimal>) -> bool {
        match self {
            Self::Standard => rate.is_some_and(|v| v > Decimal::ZERO),
            Self::Igic | Self::Ipsi => rate.is_some_and(|v| v >= Decimal::ZERO),
            Self::Zero
            | Self::Exempt
            | Self::ReverseCharge
            | Self::IntraCommunity
            | Self::Export => rate.is_some_and(|v| v.is_zero()),
            Self::OutsideScope => rate.is_none(),
        }
    }
}
