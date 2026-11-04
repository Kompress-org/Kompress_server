//! PostgreSQL relations used by accounting.

use crate::catalog::shared::schema_qualifier::quote_identifier;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub const GENERAL_LEDGER_TABLE_NAME: &str = "general_ledger";
pub const JOURNAL_LINES_TABLE_NAME: &str = "journal_lines";
pub(crate) const JOURNAL_ACCOUNT_COLUMN: &str = "account_ref";

/// Hand-entered exchange rates that take precedence over the official observation for the
/// same publication date. Users maintain it through the ordinary data API, which is why
/// it is provisioned as an ordinary managed table rather than a control-schema one.

#[derive(Clone, Debug)]
pub(crate) struct AccountingRelations {
    schema_id: i64,
    profile_name: String,
    general_ledger: String,
    journal_lines: String,
    general_ledger_storage: String,
    journal_lines_storage: String,
}

impl AccountingRelations {
    fn new(schema_id: i64, profile_name: String, control_schema: String) -> Self {
        let schema = quote_identifier(&control_schema);
        let general_ledger_storage =
            format!("{schema}.{}", quote_identifier(GENERAL_LEDGER_TABLE_NAME));
        let journal_lines_storage =
            format!("{schema}.{}", quote_identifier(JOURNAL_LINES_TABLE_NAME));
        Self {
            schema_id,
            profile_name,
            general_ledger: format!(
                "(SELECT ledger.*,
                         (SELECT period_start FROM {schema}.periods WHERE id = ledger.accounting_period_id) AS period_start,
                         (SELECT period_end FROM {schema}.periods WHERE id = ledger.accounting_period_id) AS period_end
                  FROM {general_ledger_storage} ledger WHERE ledger.schema_id = {schema_id})"
            ),
            journal_lines: format!("(SELECT * FROM {journal_lines_storage} WHERE schema_id = {schema_id})"),
            general_ledger_storage,
            journal_lines_storage,
        }
    }

    pub(crate) fn general_ledger_storage(&self) -> &str {
        &self.general_ledger_storage
    }

    pub(crate) fn journal_lines_storage(&self) -> &str {
        &self.journal_lines_storage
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

    pub(crate) fn effective_journal_lines(&self) -> String {
        format!(
            "(SELECT line.* FROM {} line WHERE NOT line.deleted AND line.reverses_line_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM {} reversal WHERE reversal.reverses_line_id = line.id))",
            self.journal_lines(), self.journal_lines(),
        )
    }
}

/// Currency the profile keeps its books in. A profile is one accounting entity, so it
/// has exactly one, recorded on the profile when accounting is
/// provisioned. Business tables may quote other currencies; those convert on posting.
pub(crate) async fn accounting_currency(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT accounting_currency FROM schemas WHERE id = $1"#,
    )
    .bind(relations.schema_id())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve accounting currency: {error}"))
    })?
    .flatten()
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-b7a9b99d2336",
            &[("v0", format!("{}", relations.profile_name()))],
        )
    })
}

/// Identifier of the managed `journal_lines` definition, used to anchor exchange-rate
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
             AND table_kind <> 'dynamic'"#,
    )
    .bind(relations.schema_id())
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve journal line metadata: {error}"))
    })?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-4b0ffe877ca5",
            &[("v0", format!("{}", relations.profile_name()))],
        )
    })
}

pub(super) async fn resolve_accounting_relations(
    pool: &PgPool,
    profile_name: &str,
) -> Result<AccountingRelations, Status> {
    crate::capabilities::runtime::selection::require_enabled(pool, profile_name, "accounting")
        .await?;
    let profile = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT schema_meta.id, schema_meta.name, namespace.nspname
           FROM schemas schema_meta
           JOIN pg_class relation ON relation.oid = schema_meta.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind <> 'dynamic' AND definition.deleted = FALSE
           GROUP BY schema_meta.id, schema_meta.name, namespace.nspname
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(profile_name)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(pool)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-4b0ffe877ca5",
            &[("v0", format!("{}", profile_name))],
        )
    })?;
    Ok(AccountingRelations::new(profile.0, profile.1, profile.2))
}

pub(crate) async fn resolve_accounting_relations_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<AccountingRelations, Status> {
    find_accounting_relations_in_transaction(tx, profile_name)
        .await?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-4b0ffe877ca5",
                &[("v0", format!("{}", profile_name))],
            )
        })
}

pub(crate) async fn find_accounting_relations_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<Option<AccountingRelations>, Status> {
    if !crate::capabilities::for_profile_on(&mut **tx, profile_name)
        .await?
        .contains("accounting")
    {
        return Ok(None);
    }
    let profile = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT schema_meta.id, schema_meta.name, namespace.nspname
           FROM schemas schema_meta
           JOIN pg_class relation ON relation.oid = schema_meta.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind <> 'dynamic' AND definition.deleted = FALSE
           GROUP BY schema_meta.id, schema_meta.name, namespace.nspname
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(profile_name)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting lookup failed: {error}")))?;
    Ok(profile.map(|(schema_id, profile_name, control_schema)| {
        AccountingRelations::new(schema_id, profile_name, control_schema)
    }))
}

pub(crate) async fn resolve_accounting_relations_for_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile = sqlx::query_as::<_, (i64, String, String)>(
        r#"SELECT schema_meta.id, schema_meta.name, namespace.nspname
           FROM schemas schema_meta
           JOIN pg_class relation ON relation.oid = schema_meta.tableoid
           JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE schema_meta.id = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind <> 'dynamic' AND definition.deleted = FALSE
           GROUP BY schema_meta.id, schema_meta.name, namespace.nspname
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
    )
    .bind(schema_id)
    .bind(GENERAL_LEDGER_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-441d755b675f"))?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        &profile.1,
        "accounting",
    )
    .await?;
    Ok(AccountingRelations::new(profile.0, profile.1, profile.2))
}
