use sqlx::PgPool;
use tonic::Status;

use crate::auth::rbac;

/// Allows the managed account catalogue to be searched without granting direct
/// row access to its internal hierarchy table. Account paths are part of the
/// public ACCOUNTING input contract, so a role that may read an accounting
/// table in the profile may discover those paths while filling its forms.
pub(super) async fn authorize_catalog_search(
    pool: &PgPool,
    role: &str,
    profile: &str,
) -> Result<(), Status> {
    let accounting_tables = sqlx::query_scalar::<_, i64>(
        r#"
        SELECT definition.id
        FROM table_accounting_definitions accounting
        JOIN table_definitions definition
          ON definition.id = accounting.table_definition_id
        JOIN schemas schema
          ON schema.id = definition.schema_id
        WHERE schema.name = $1
          AND definition.deleted = FALSE
        "#,
    )
    .bind(profile)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to resolve accounting table access: {error}"
        ))
    })?;

    for table_definition_id in accounting_tables {
        if rbac::may_read_table_definition(pool, role, table_definition_id).await? {
            return Ok(());
        }
    }

    let object = rbac::table_object(profile, super::LEDGER_ACCOUNTS_TABLE_NAME);
    Err(Status::permission_denied(format!(
        "Role '{role}' may not perform '{}' on '{object}'",
        rbac::action::READ,
    )))
}
