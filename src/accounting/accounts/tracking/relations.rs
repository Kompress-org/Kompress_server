//! PostgreSQL relation for the account-balance projection.

use sqlx::Postgres;
use tonic::Status;

pub const LEDGER_ACCOUNTS_TABLE_NAME: &str = "ledger_accounts";

#[derive(Clone, Debug)]
pub(crate) struct AccountTrackingRelation {
    profile_name: String,
    table: String,
}

impl AccountTrackingRelation {
    fn new(profile_name: String) -> Self {
        let table = format!(
            "{}.{}",
            quote_identifier(&profile_name),
            quote_identifier(LEDGER_ACCOUNTS_TABLE_NAME)
        );
        Self {
            profile_name,
            table,
        }
    }

    pub(crate) fn profile_name(&self) -> &str {
        &self.profile_name
    }

    pub(crate) fn table(&self) -> &str {
        &self.table
    }
}

pub(crate) async fn resolve_account_tracking_relation<'e, E>(
    executor: E,
    profile_name: &str,
) -> Result<AccountTrackingRelation, Status>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let profile_name = sqlx::query_scalar::<_, String>(
        r#"SELECT schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name = $2
             AND definition.table_kind = 'system'"#,
    )
    .bind(profile_name)
    .bind(LEDGER_ACCOUNTS_TABLE_NAME)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Account tracking lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Account tracking is not enabled for profile '{profile_name}'"
        ))
    })?;
    Ok(AccountTrackingRelation::new(profile_name))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
