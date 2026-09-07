use common::proto::komp_ac::exchange_rates::ExchangeRateSelection;
use common::proto::komp_ac::tables_data::{
    PostTableDataRequest, PostTableDataResponse, PutTableDataRequest, PutTableDataResponse,
};
use prost::Message;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

use crate::capabilities::{Extensions, RowOptions};
use crate::search::IndexCommand;

fn posting_options(selection: ExchangeRateSelection) -> RowOptions {
    let fingerprint = selection.encode_to_vec();
    let mut values = Extensions::default();
    values.insert(super::capability::PostingOptions(selection));
    RowOptions::new(values, fingerprint)
}

pub async fn post_accounting_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    exchange_rate_selection: ExchangeRateSelection,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
        db_pool,
        request,
        Some(posting_options(exchange_rate_selection)),
        actor_id,
        idempotency_key,
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await
}

pub async fn put_accounting_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    exchange_rate_selection: ExchangeRateSelection,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        confirmed,
        expected_affected_profiles,
        Some(posting_options(exchange_rate_selection)),
        Some(actor_id),
    )
    .await
}
