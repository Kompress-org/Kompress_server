use super::{current::Current, provider_failed};
use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing as api;
use tonic::Status;

pub(in crate::modules::einvoicing) fn submission(value: serde_json::Value) -> Option<api::SubmissionBilling> {
    let digital_postman::SubmissionBilling { plan, balance_cents, replayed } = serde_json::from_value(value).ok()?;
    Some(api::SubmissionBilling { plan, balance_cents, replayed })
}

pub(in crate::modules::einvoicing) async fn set_threshold(
    db: &DatabaseContext,
    input: &api::SetNotifyThresholdRequest,
) -> Result<(), Status> {
    let pct = input
        .pct
        .filter(|pct| *pct <= 100)
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::InvalidArgument, "server-postman-percentage", &[("min", "0".into()), ("max", "100".into())],
        ))?;
    let current =
        Current::load(db, input.account.as_ref(), api::ProviderCapability::Credit).await?;
    let (provider, _) = current.provider(db).await?;
    provider
        .set_threshold(pct as u8)
        .await
        .map_err(|error| match error.http_status {
            400 | 422 => crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-percentage-rejected"),
            _ => provider_failed(error),
        })
}
