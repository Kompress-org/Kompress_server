use sqlx::{PgExecutor, PgPool};
use tonic::Status;

pub fn is_user_maintained_system_table(table_name: &str) -> bool {
    crate::capabilities::registry()
        .system_table_policy(table_name)
        .is_some_and(|policy| policy.access == crate::capabilities::contracts::SystemAccess::Editable)
}

pub fn validate_user_maintained_system_table_write<'a>(
    table_name: &str,
    _columns: impl Iterator<Item = &'a str>,
    _inserting: bool,
) -> Result<(), Status> {
    if let Some(message) = crate::capabilities::registry()
        .system_table_policy(table_name)
        .and_then(|policy| policy.write_error)
    {
        return Err(Status::failed_precondition(message));
    }
    Ok(())
}

/// Guard for row writes, including system tables maintained by the profile.
pub async fn reject_system_table_rows_by_name(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    let table_id: i64 = sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition
         WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2 AND definition.deleted = FALSE",
    ).bind(schema_id).bind(common::alias::canonical_table_name(table_name))
        .fetch_optional(db_pool).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    super::features::require(
        db_pool,
        table_id,
        common::proto::komp_ac::table_definition::CatalogFeature::WriteRows,
    )
    .await
}

pub async fn reject_system_table_rows_by_id(
    executor: impl PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<(), Status> {
    super::features::require(
        executor,
        table_definition_id,
        common::proto::komp_ac::table_definition::CatalogFeature::DeleteRows,
    )
    .await
}
