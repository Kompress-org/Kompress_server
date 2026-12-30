/// The billing facts kept with a stored delivery. The provider names no
/// currency, so the balance is for display and not for calculation.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SubmissionBilling {
    pub plan: Option<String>,
    pub balance_cents: Option<i64>,
    pub replayed: bool,
}
