use crate::catalog::shared::schema_qualifier::quote_identifier;
use common::proto::komp_ac::accounting::{Account, EnsureAccountRequest};
use sqlx::PgPool;
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use tonic::Status;

use crate::column_types::money::normalize_currency_code;
use crate::modules::accounting::accounts::AccountPath;
use crate::modules::accounting::relations::{AccountingRelations, accounting_currency};

use super::relations::resolve_account_tracking_relation;

pub(crate) async fn ensure_account_path(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    account: &AccountPath,
    denomination_currency: &str,
) -> Result<i64, Status> {
    let accounting_currency = accounting_currency(tx, accounting).await?;
    let denomination_currency = normalize_currency_code(denomination_currency)?;
    if denomination_currency != accounting_currency {
        crate::currency_conversion::validate_currency(
            tx,
            accounting.profile_name(),
            crate::column_types::money::require_iso_currency_code(&denomination_currency)
                .map_err(Status::invalid_argument)?,
            false,
        )
        .await?;
    }
    let accounts = resolve_account_tracking_relation(&mut **tx, accounting.profile_name()).await?;
    let mut parent_account_id = None;
    // One upsert per level, carrying the resolved id down as the next parent.
    // ledger_accounts_sibling_unique is the account's identity, so conflicting on it
    // resolves an existing node and inserts a missing one in the same step.
    let leaf_index = account.segments().len() - 1;
    for (index, segment) in account.segments().iter().enumerate() {
        let currency = if index == leaf_index {
            &denomination_currency
        } else {
            &accounting_currency
        };
        let (account_id, stored_currency) = sqlx::query_as::<_, (i64, String)>(
            sqlx::AssertSqlSafe(format!(
                r#"INSERT INTO {} (schema_id, segment, parent_account_id, denomination_currency, full_path)
                   VALUES ({profile_id}, $1, $2, $3, $4)
                   ON CONFLICT ON CONSTRAINT ledger_accounts_sibling_unique DO UPDATE
                   SET segment = EXCLUDED.segment
                   RETURNING id, denomination_currency"#,
                accounts.storage(),
                profile_id = accounts.schema_id()
            )),
        )
        .bind(segment)
        .bind(parent_account_id)
        .bind(currency)
        .bind(account.segments()[..=index].join("/"))
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve account path: {error}")))?;
        if stored_currency != *currency {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-8993e8f3af69",
                &[
                    ("v0", format!("{}", account.segments()[..=index].join("/"))),
                    ("v1", format!("{}", stored_currency)),
                    ("v2", format!("{}", currency)),
                ],
            ));
        }
        parent_account_id = Some(account_id);
    }
    parent_account_id.ok_or_else(|| crate::error::internal("Validated account path was empty"))
}

pub async fn ensure_account(
    _db_pool: &PgPool,
    _request: EnsureAccountRequest,
) -> Result<Account, Status> {
    Err(crate::i18n::status(
        tonic::Code::FailedPrecondition,
        "server-463590062e0c",
    ))
}

pub(crate) async fn resolve_account_path_id(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    account: &AccountPath,
    denomination_currency: &str,
) -> Result<i64, Status> {
    let denomination_currency = normalize_currency_code(denomination_currency)?;
    let accounts = resolve_account_tracking_relation(&mut **tx, accounting.profile_name()).await?;
    let (source_table, source_column) = crate::modules::accounting::account_source_for_profile(
        &mut **tx,
        accounting.profile_name(),
    )
    .await?
    .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-0e4b405d09a8"))?;
    let source = format!(
        "{}.{}",
        quote_identifier(accounting.profile_name()),
        quote_identifier(&source_table),
    );
    let sql = format!(
        r#"SELECT account.id
           FROM {} account
           JOIN {source} source
             ON source.{} = account.id AND source.deleted = FALSE
           WHERE account.full_path = $1
             AND account.denomination_currency = $2
             AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    );
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
        .bind(account.as_external())
        .bind(&denomination_currency)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3e099d001491",
                &[
                    ("v0", format!("{}", account.as_external())),
                    ("v1", format!("{}", denomination_currency)),
                ],
            )
        })
}

/// The account at `account`, whatever its currency: the row takes its currency
/// from the account, not the other way round.
pub async fn resolve_external_account_id(
    db_pool: &PgPool,
    profile_name: &str,
    account: &str,
) -> Result<i64, Status> {
    let path = AccountPath::parse(account).map_err(Status::invalid_argument)?;
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;
    let full_path = path.as_external();
    let paths = load_account_full_paths(db_pool, &accounts).await?;
    let not_found = async |existing_prefix: &str| -> Result<i64, Status> {
        // What the client offers when it proposes creating this account.
        let currency = sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency FROM schemas WHERE name = $1",
        )
        .bind(profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to resolve accounting currency: {error}"))
        })?
        .flatten()
        .unwrap_or_default();
        Err(crate::tables_data::status::account_not_found(
            &full_path,
            existing_prefix,
            &currency,
        ))
    };
    if !paths.values().any(|candidate| candidate == &full_path) {
        let existing_prefix = paths
            .values()
            .filter(|candidate| {
                full_path
                    .strip_prefix(candidate.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/'))
            })
            .max_by_key(|candidate| candidate.len())
            .cloned()
            .unwrap_or_default();
        return not_found(&existing_prefix).await;
    }
    let (source_table, source_column) =
        crate::modules::accounting::account_source_for_profile(db_pool, profile_name)
            .await?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-0e4b405d09a8")
            })?;
    let source = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(&source_table),
    );
    let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT account.id
           FROM {} account
           JOIN {source} source
             ON source.{} = account.id AND source.deleted = FALSE
           WHERE account.full_path = $1 AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(&full_path)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?;
    match account_id {
        Some(account_id) => Ok(account_id),
        None => not_found("").await,
    }
}

/// `account_id` names a live account of the chart.
pub(crate) async fn validate_account_id(
    db_pool: &PgPool,
    profile_name: &str,
    account_id: i64,
) -> Result<i64, Status> {
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;
    let (source_table, source_column) =
        crate::modules::accounting::account_source_for_profile(db_pool, profile_name)
            .await?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-0e4b405d09a8")
            })?;
    let source = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(&source_table)
    );
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT account.id
           FROM {} account
           JOIN {source} source ON source.{} = account.id AND source.deleted = FALSE
           WHERE account.id = $1 AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(account_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to validate account: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-d60356a35aa8",
            &[
                ("v0", format!("{}", account_id)),
                ("v1", format!("{}", profile_name)),
            ],
        )
    })
}

pub async fn external_account_for_id(
    db_pool: &PgPool,
    profile_name: &str,
    account_id: i64,
) -> Result<String, Status> {
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT full_path
           FROM {}
           WHERE id = $1 AND deleted = FALSE"#,
        accounts.table()
    )))
    .bind(account_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account path: {error}")))?
    .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))
}

/// Stored full paths for every account in the profile, keyed by id.
pub(crate) async fn load_account_full_paths(
    executor: impl sqlx::PgExecutor<'_>,
    accounts: &super::relations::AccountTrackingRelation,
) -> Result<BTreeMap<i64, String>, Status> {
    sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, full_path
           FROM {}
           WHERE deleted = FALSE"#,
        accounts.table()
    )))
    .fetch_all(executor)
    .await
    .map(|rows| rows.into_iter().collect())
    .map_err(|error| crate::error::internal(format!("Failed to load account paths: {error}")))
}

pub(crate) async fn load_account_paths(
    executor: impl sqlx::PgExecutor<'_>,
    accounts: &super::relations::AccountTrackingRelation,
) -> Result<BTreeMap<i64, Vec<String>>, Status> {
    load_account_full_paths(executor, accounts)
        .await?
        .into_iter()
        .map(|(id, path)| {
            AccountPath::parse(&path)
                .map(|path| (id, path.segments().to_vec()))
                .map_err(crate::error::internal)
        })
        .collect()
}
