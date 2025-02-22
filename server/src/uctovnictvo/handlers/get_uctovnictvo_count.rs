// src/uctovnictvo/handlers/get_uctovnictvo_count.rs
use tonic::Status;
use sqlx::PgPool;
use common::proto::multieko2::common::{CountResponse, Empty};

pub async fn get_uctovnictvo_count(
    db_pool: &PgPool,
    _request: Empty,
) -> Result<CountResponse, Status> {
    let count: i64 = sqlx::query_scalar!(
        r#"
        SELECT COUNT(*) AS count
        FROM uctovnictvo
        WHERE deleted = FALSE
        "#
    )
    .fetch_one(db_pool)
    .await
    .map_err(|e| Status::internal(e.to_string()))?
    .unwrap_or(0);

    Ok(CountResponse { count })
}
