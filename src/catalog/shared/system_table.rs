use sqlx::{PgConnection, PgExecutor};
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
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, message));
    }
    Ok(())
}

/// Guard for row writes, including system tables maintained by the profile.
pub async fn reject_system_table_rows_by_name(
    connection: &mut PgConnection,
    schema_id: i64,
    table_name: &str,
) -> Result<(), Status> {
    let table_id = crate::catalog::repo::tables::id_in_schema(&mut *connection, schema_id, table_name)
        .await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    super::features::require(
        connection,
        table_id,
        common::proto::kompress::table_definition::CatalogFeature::WriteRows,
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
        common::proto::kompress::table_definition::CatalogFeature::DeleteRows,
    )
    .await
}
