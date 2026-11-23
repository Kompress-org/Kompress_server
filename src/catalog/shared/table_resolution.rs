use sqlx::PgExecutor;
use tonic::Status;

use crate::catalog::repo;

pub use crate::catalog::repo::profiles::GLOBAL_SCHEMA_NAME;

#[derive(Clone, Debug)]
pub struct ResolvedTable {
    pub schema_id: i64,
    pub schema_name: String,
    pub table_definition_id: i64,
    pub table_name: String,
    pub is_global: bool,
}

/// Resolves a table as the selected profile sees it. Creation prevents a local
/// table from sharing a visible name with a global table.
pub async fn resolve_visible_table(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
    table_name: &str,
) -> Result<ResolvedTable, Status> {
    let table = repo::tables::find_visible(executor, profile_name, table_name)
        .await
        .map_err(|error| crate::error::internal(format!("Table resolution failed: {error}")))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    Ok(ResolvedTable {
        schema_id: table.schema_id,
        schema_name: table.schema_name,
        table_definition_id: table.table_definition_id,
        table_name: table.table_name,
        is_global: table.is_global,
    })
}

pub async fn require_data_scope(
    executor: impl PgExecutor<'_>,
    profile_name: &str,
) -> Result<i64, Status> {
    repo::profiles::id_by_name(executor, profile_name)
        .await
        .map_err(|error| crate::error::internal(format!("Profile lookup failed: {error}")))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-999930725d06"))
}
