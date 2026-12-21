use super::{Decimal, Status, invalid_document};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum VatCategory {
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
    pub(super) fn parse(code: &str) -> Result<Self, Status> {
        Ok(match code {
            "S" => Self::Standard,
            "Z" => Self::Zero,
            "E" => Self::Exempt,
            "AE" => Self::ReverseCharge,
            "O" => Self::OutsideScope,
            "K" => Self::IntraCommunity,
            "G" => Self::Export,
            "L" => Self::Igic,
            "M" => Self::Ipsi,
            _ => return Err(invalid_document("unsupported VAT category")),
        })
    }

    pub(super) fn code(self) -> &'static str {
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

    pub(super) fn accepts_rate(self, rate: Option<Decimal>) -> bool {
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

    // PEPPOL-EN16931-P0104 through P0111 compare upper-case VATEX codes.
    pub(super) fn for_reason(code: &str) -> Option<Self> {
        match code.to_ascii_uppercase().as_str() {
            "VATEX-EU-G" => Some(Self::Export),
            "VATEX-EU-O" => Some(Self::OutsideScope),
            "VATEX-EU-IC" => Some(Self::IntraCommunity),
            "VATEX-EU-AE" => Some(Self::ReverseCharge),
            "VATEX-EU-D" | "VATEX-EU-F" | "VATEX-EU-I" | "VATEX-EU-J" => Some(Self::Exempt),
            _ => None,
        }
    }
}
