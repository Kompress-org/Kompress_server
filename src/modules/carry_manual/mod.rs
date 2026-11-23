mod capability;
mod metadata;
pub(crate) mod rules;
mod schema;
mod tables;

pub(crate) use capability::CarryManualCapability;
pub(crate) use rules::{ALLOCATIONS, CONDITIONS, LINES, TRANSFERS};
pub(crate) const ID: &str = "carry_manual";

pub(crate) async fn enabled(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_id: i64,
) -> Result<bool, tonic::Status> {
    Ok(crate::capabilities::for_schema_on(&mut **tx, schema_id)
        .await?
        .contains(ID))
}

pub(crate) async fn has_dependents(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_id: i64,
    period_id: i64,
) -> Result<bool, tonic::Status> {
    if !enabled(tx, schema_id).await? {
        return Ok(false);
    }
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM carryovers WHERE source_period_id = $1 AND deleted = FALSE) AS "exists!""#,
        period_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)
}
