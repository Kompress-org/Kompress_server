// src/tables_data/operations/get_table_data_count.rs
use common::proto::komp_ac::common::CountResponse;
use common::proto::komp_ac::tables_data::GetTableDataCountRequest;
use sqlx::PgPool;
use tonic::Status;

pub async fn get_table_data_count(
    db_pool: &PgPool,
    request: GetTableDataCountRequest,
) -> Result<CountResponse, Status> {
    crate::catalog::table_resolution::require_data_scope(db_pool, &request.profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;

    let count = crate::tables_data::navigation_index::visible_total(
        db_pool,
        resolved.table_definition_id,
    )
    .await?;
    Ok(CountResponse {
        count: i64::try_from(count)
            .map_err(|_| Status::out_of_range("Visible row count exceeds the supported range"))?,
    })
}
