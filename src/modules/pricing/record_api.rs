use common::proto::komp_ac::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, PutTableDataResponse,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::{RowOptions, RowOptionsRequest};
use crate::currency_conversion::CurrencyConversionOptions;
use crate::search::IndexCommand;

use super::options::SaveOptions;

async fn options(
    pool: &PgPool,
    profile: &str,
    pricing: SaveOptions,
    accounting_conversion: Option<CurrencyConversionOptions>,
) -> Result<RowOptions, Status> {
    let accounting =
        accounting_conversion.map(|conversion| RowOptionsRequest::Accounting(conversion).prepare());
    let options = RowOptions::with_pricing(accounting, pricing)?;
    crate::capabilities::for_profile(pool, profile)
        .await?
        .validate_row_options(Some(options.values()))?;
    Ok(options)
}

pub(super) async fn post(
    pool: &PgPool,
    request: PostTableDataRequest,
    pricing: SaveOptions,
    accounting_conversion: Option<CurrencyConversionOptions>,
    actor: Uuid,
    idempotency_key: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    let options = options(pool, &request.profile_name, pricing, accounting_conversion).await?;
    crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
        pool, request, Some(options), actor, idempotency_key, indexer, timezone, phone_country,
    ).await
}

pub(super) async fn put(
    pool: &PgPool,
    request: PutTableDataRequest,
    pricing: SaveOptions,
    accounting_conversion: Option<CurrencyConversionOptions>,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    if request.data.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2fdaa5598fb7",
        ));
    }
    let options = options(pool, &request.profile_name, pricing, accounting_conversion).await?;
    crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
        pool,
        request,
        indexer,
        timezone,
        phone_country,
        confirmed,
        expected_affected_profiles,
        Some(options),
        Some(actor),
    )
    .await
}
