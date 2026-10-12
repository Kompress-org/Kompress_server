//! PostgreSQL relation for the account-balance projection.

use sqlx::Postgres;
use tonic::Status;

pub const LEDGER_ACCOUNTS_TABLE_NAME: &str = "ledger_accounts";

#[derive(Clone, Debug)]
pub(crate) struct AccountTrackingRelation {
    profile_name: String,
    schema_id: i64,
    table: String,
    storage: String,
}

impl AccountTrackingRelation {
    fn new(schema_id: i64, profile_name: String, control_schema: String) -> Self {
        let storage = format!(
            "{}.{}",
            quote_identifier(&control_schema),
            quote_identifier(LEDGER_ACCOUNTS_TABLE_NAME),
        );
        Self {
            profile_name,
            schema_id,
            table: format!("(SELECT * FROM {storage} WHERE schema_id = {schema_id})"),
            storage,
        }
    }

    pub(crate) fn schema_id(&self) -> i64 {
        self.schema_id
    }

    pub(crate) fn storage(&self) -> &str {
        &self.storage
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
    let (schema_id, profile_name, control_schema) = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT schema_meta.id, schema_meta.name, namespace.nspname
           FROM schemas schema_meta
           JOIN pg_class relation ON relation.oid = schema_meta.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           JOIN table_definitions definition ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name = $2
             AND definition.table_kind = 'system' AND definition.deleted = FALSE"#,
    )
    .bind(profile_name)
    .bind(LEDGER_ACCOUNTS_TABLE_NAME)
    .fetch_optional(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Account tracking lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-51e6b847ab69",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    Ok(AccountTrackingRelation::new(
        schema_id,
        profile_name,
        control_schema,
    ))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
