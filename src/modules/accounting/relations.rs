//! Profile accounting context resolved for static `journal_books` and `journal_lines` tables.
//!
//! # Tenant isolation invariant
//! `journal_books` and `journal_lines` are shared multi-tenant tables across all
//! profiles — there is no per-profile schema or view isolating them. **Every**
//! query, `UPDATE`, `DELETE`, `JOIN`, and subquery (including `EXISTS` reversal
//! checks) touching `journal_books` or `journal_lines` MUST explicitly scope
//! each table reference by `schema_id` (via [`AccountingRelations::schema_id`]).
//! Never query by `id` alone. Enforced by
//! `server/tests/architecture/test_accounting_tenant_isolation.py`.

use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

pub const JOURNAL_BOOKS_TABLE_NAME: &str = "journal_books";
pub const JOURNAL_LINES_TABLE_NAME: &str = "journal_lines";
pub(crate) const JOURNAL_ACCOUNT_COLUMN: &str = "account_ref";

/// Verified profile context proving accounting is enabled and provisioned.
///
/// Pass [`Self::schema_id`] to every `journal_books` and `journal_lines` query
/// to preserve cross-profile tenant isolation.
#[derive(Clone, Debug)]
pub(crate) struct AccountingRelations {
    schema_id: i64,
    profile_name: String,
}

impl AccountingRelations {
    fn new(schema_id: i64, profile_name: String) -> Self {
        Self {
            schema_id,
            profile_name,
        }
    }

    pub(crate) fn schema_id(&self) -> i64 {
        self.schema_id
    }

    pub(crate) fn profile_name(&self) -> &str {
        &self.profile_name
    }
}

/// Currency the profile keeps its books in. A profile is one accounting entity, so it
/// has exactly one, recorded on the profile when accounting is
/// provisioned. Business tables may quote other currencies; those convert on posting.
pub(crate) async fn accounting_currency(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
) -> Result<String, Status> {
    crate::catalog::repo::profiles::accounting_currency_by_id(&mut **tx, relations.schema_id())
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
    sqlx::query_scalar!(
        r#"SELECT id
           FROM table_definitions
           WHERE deleted = FALSE AND schema_id = $1
             AND table_name = $2
             AND table_kind <> 'dynamic'"#,
        relations.schema_id(),
        JOURNAL_LINES_TABLE_NAME,
    )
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
    let profile = sqlx::query!(
        r#"SELECT schema_meta.id, schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE definition.deleted = FALSE AND schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind <> 'dynamic'
           GROUP BY schema_meta.id, schema_meta.name
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
        profile_name,
        JOURNAL_BOOKS_TABLE_NAME,
        JOURNAL_LINES_TABLE_NAME,
    )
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
    Ok(AccountingRelations::new(profile.id, profile.name))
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
    let profile = sqlx::query!(
        r#"SELECT schema_meta.id, schema_meta.name
           FROM schemas schema_meta
           JOIN table_definitions definition
             ON definition.schema_id = schema_meta.id
           WHERE definition.deleted = FALSE AND schema_meta.name = $1
             AND definition.table_name IN ($2, $3)
             AND definition.table_kind <> 'dynamic'
           GROUP BY schema_meta.id, schema_meta.name
           HAVING COUNT(DISTINCT definition.table_name) = 2"#,
        profile_name,
        JOURNAL_BOOKS_TABLE_NAME,
        JOURNAL_LINES_TABLE_NAME,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting lookup failed: {error}")))?;
    Ok(profile.map(|profile| AccountingRelations::new(profile.id, profile.name)))
}

pub(crate) async fn resolve_accounting_relations_for_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let relations = resolve_accounting_relations_for_enabled_schema(tx, schema_id).await?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        relations.profile_name(),
        "accounting",
    )
    .await?;
    Ok(relations)
}

/// Resolves accounting relations when the caller has already verified that the
/// `accounting` module is enabled for `schema_id` in this transaction.
pub(crate) async fn resolve_accounting_relations_for_enabled_schema(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<AccountingRelations, Status> {
    let profile = sqlx::query_as::<_, (i64, String)>(
        "SELECT schema_meta.id, schema_meta.name
         FROM schemas schema_meta
         JOIN table_definitions definition
           ON definition.schema_id = schema_meta.id
         WHERE definition.deleted = FALSE AND schema_meta.id = $1
           AND definition.table_name IN ($2, $3)
           AND definition.table_kind <> 'dynamic'
         GROUP BY schema_meta.id, schema_meta.name
         HAVING COUNT(DISTINCT definition.table_name) = 2",
    )
    .bind(schema_id)
    .bind(JOURNAL_BOOKS_TABLE_NAME)
    .bind(JOURNAL_LINES_TABLE_NAME)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting lookup failed: {error}")))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-441d755b675f"))?;
    Ok(AccountingRelations::new(profile.0, profile.1))
}
