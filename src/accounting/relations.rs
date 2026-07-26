use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub const GENERAL_LEDGER_TABLE_NAME: &str = "general_ledger";
pub const JOURNAL_LINES_TABLE_NAME: &str = "journal_lines";

#[derive(Clone, Debug)]
pub(crate) struct AccountingRelations {
    schema_id: i64,
    profile_name: String,
    general_ledger: String,
    journal_lines: String,
}

impl AccountingRelations {
    fn new(schema_id: i64, profile_name: String) -> Self {
        let schema = quote_identifier(&profile_name);
        Self {
            schema_id,
            profile_name,
            general_ledger: format!("{schema}.{}", quote_identifier(GENERAL_LEDGER_TABLE_NAME)),
            journal_lines: format!("{schema}.{}", quote_identifier(JOURNAL_LINES_TABLE_NAME)),
        }
    }

    pub(crate) fn schema_id(&self) -> i64 {
        self.schema_id
    }

    pub(crate) fn profile_name(&self) -> &str {
        &self.profile_name
    }

    pub(crate) fn general_ledger(&self) -> &str {
        &self.general_ledger
    }

    pub(crate) fn journal_lines(&self) -> &str {
        &self.journal_lines
    }
}

/// Currency the profile keeps its books in. A profile is one accounting entity, so it
/// has exactly one, recorded on the general ledger definition when accounting is
/// provisioned. Business tables may quote other currencies; those convert on posting.
pub(crate) async fn accounting_base_currency(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT base_currency
           FROM table_definitions
           WHERE schema_id = $1
             AND table_name = $2
             AND table_kind = 'system'"#,
    )
    .bind(relations.schema_id())
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        Status::internal(format!("Failed to resolve accounting currency: {error}"))
    })?
    .flatten()
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Profile '{}' has no accounting currency recorded on its general ledger",
            relations.profile_name()
        ))
    })
}

/// Month the profile's fiscal year begins, 1-12. Recorded once when accounting is
/// provisioned, because a profile is one accounting entity and keeps one fiscal year.
pub(crate) async fn fiscal_year_start_month(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
) -> Result<u32, Status> {
    let month = sqlx::query_scalar::<_, i16>(
        r#"SELECT fiscal_year_start_month
           FROM accounting_settings
           WHERE schema_id = $1"#,
    )
    .bind(relations.schema_id())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to resolve fiscal year: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Profile '{}' has no fiscal year recorded",
            relations.profile_name()
        ))
    })?;
    u32::try_from(month).map_err(|_| {
        Status::internal(format!("Profile '{}' has an invalid fiscal year", relations.profile_name()))
    })
}

/// Identifier of the managed `journal_lines` definition, used to anchor ECB
/// conversion evidence to the amount column of a posted line.
pub(crate) async fn journal_lines_definition_id(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
) -> Result<i64, Status> {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT id
           FROM table_definitions
           WHERE schema_id = $1
             AND table_name = $2
             AND table_kind = 'system'"#,
    )
    .bind(relations.schema_id())
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to resolve journal line metadata: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting is not enabled for profile '{}'",
            relations.profile_name()
        ))
    })
}

pub(super) async fn resolve_accounting_relations(
    pool: &PgPool,
    profile_name: &str,
) -> Result<AccountingRelations, Status> {
    let profile = sqlx::query_as::<_, (i64, String)>(
        r#"SELECT schema_meta.id, schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind = 'system'
           GROUP BY schema_meta.id, schema_meta.name
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(profile_name)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(pool)
    .await
    .map_err(|error| Status::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting is not enabled for profile '{profile_name}'"
        ))
    })?;
    Ok(AccountingRelations::new(profile.0, profile.1))
}

pub(crate) async fn resolve_accounting_relations_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<AccountingRelations, Status> {
    let profile = sqlx::query_as::<_, (i64, String)>(
        r#"SELECT schema_meta.id, schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind = 'system'
           GROUP BY schema_meta.id, schema_meta.name
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(profile_name)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Accounting is not enabled for profile '{profile_name}'"
        ))
    })?;
    Ok(AccountingRelations::new(profile.0, profile.1))
}

pub(super) async fn resolve_accounting_relations_for_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile = sqlx::query_as::<_, (i64, String)>(
        r#"SELECT schema_meta.id, schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.id = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind = 'system'
           GROUP BY schema_meta.id, schema_meta.name
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(schema_id)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| Status::failed_precondition("Accounting is not enabled for this profile"))?;
    Ok(AccountingRelations::new(profile.0, profile.1))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
