//! The company guide shows billing only in the answer to a submission. Its
//! account, credit, notification and statistics resources name no fields.
use serde_json::Value;

/// Only keep recognized billing facts, never the raw response. The provider
/// names no currency, so the balance is for display and not for calculation.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct SubmissionBilling {
    pub plan: Option<String>,
    pub balance_cents: Option<i64>,
    pub replayed: bool,
}

pub(crate) fn submission_billing(body: &str, replayed: bool) -> Option<SubmissionBilling> {
    let body: Value = serde_json::from_str(body).ok()?;
    let plan = body["billing"].as_str()
        .filter(|text| !text.trim().is_empty() && text.len() <= 256 && !text.contains('\0'))
        .map(str::to_owned);
    let balance_cents = body["balanceCents"].as_i64();
    (replayed || plan.is_some() || balance_cents.is_some())
        .then_some(SubmissionBilling { plan, balance_cents, replayed })
}
