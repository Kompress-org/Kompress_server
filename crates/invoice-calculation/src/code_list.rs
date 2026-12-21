//! The published code lists of OpenPeppol BIS Billing 3.0.22.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CodeList {
    /// ISO 4217
    Currency,
    /// ISO 3166-1
    Country,
    /// UNCL4461
    PaymentMeans,
    /// UN/ECE Recommendation 20 with 21
    Unit,
    /// UNCL5189
    AllowanceReason,
    /// UNCL7161
    ChargeReason,
}

impl CodeList {
    pub fn contains(self, code: &str) -> bool {
        self.codes().split_ascii_whitespace().any(|known| known == code)
    }

    fn codes(self) -> &'static str {
        match self {
            Self::Currency => include_str!("codes/ISO4217.txt"),
            Self::Country => include_str!("codes/ISO3166.txt"),
            Self::PaymentMeans => include_str!("codes/UNCL4461.txt"),
            Self::Unit => include_str!("codes/UNECERec20.txt"),
            Self::AllowanceReason => include_str!("codes/UNCL5189.txt"),
            Self::ChargeReason => include_str!("codes/UNCL7161.txt"),
        }
    }
}
