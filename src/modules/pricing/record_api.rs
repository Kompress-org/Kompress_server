use common::proto::kompress::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, PutTableDataResponse,
};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::RowOptions;
use crate::search::IndexCommand;

use super::options::SaveOptions;

pub(super) async fn options(
    pool: &PgPool,
    profile: &str,
    pricing: SaveOptions,
) -> Result<RowOptions, Status> {
    let options = RowOptions::with_pricing(None, pricing)?;
    crate::capabilities::for_profile(pool, profile)
        .await?
        .validate_row_options(Some(options.values()))?;
    Ok(options)
}

pub(super) async fn post(
    pool: &PgPool,
    request: PostTableDataRequest,
    pricing: SaveOptions,
    actor: Uuid,
    idempotency_key: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    let options = options(pool, &request.profile_name, pricing).await?;
    crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
        pool, request, Some(options), actor, idempotency_key, indexer, timezone, phone_country,
    ).await
}

pub(super) async fn put(
    pool: &PgPool,
    request: PutTableDataRequest,
    pricing: SaveOptions,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    review: Option<common::proto::kompress::tables_data::OwnerMoveReview>,
) -> Result<PutTableDataResponse, Status> {
    if request.data.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2fdaa5598fb7",
        ));
    }
    let options = options(pool, &request.profile_name, pricing).await?;
    crate::tables_data::operations::put_table_data::put_table_data_attempt(
        pool,
        request,
        indexer,
        timezone,
        phone_country,
        confirmed,
        &expected_affected_profiles,
        Some(options),
        Some(actor),
        crate::tables_data::operations::computed_value::ComputedValues::Supplied,
        review,
    )
    .await
}
