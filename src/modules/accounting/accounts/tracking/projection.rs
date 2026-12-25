use crate::catalog::shared::schema_qualifier::quote_identifier;
use sqlx::PgPool;
use sqlx::{Postgres, Transaction};
use std::collections::{BTreeMap, HashMap, HashSet};
use tonic::Status;

use crate::column_types::money::normalize_currency_code;
use crate::modules::accounting::accounts::AccountNumber;
use crate::modules::accounting::relations::{AccountingRelations, accounting_currency};

use super::relations::resolve_account_tracking_relation;

pub(crate) async fn ensure_account_number(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    account: &AccountNumber,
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
    let (account_id, stored_currency) = sqlx::query_as::<_, (i64, String)>(
        sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO {} (schema_id, number, denomination_currency)
               VALUES ({profile_id}, $1, $2)
               ON CONFLICT (schema_id, number) DO UPDATE SET number = EXCLUDED.number
               RETURNING id, denomination_currency"#,
            accounts.storage(),
            profile_id = accounts.schema_id()
        )),
    )
    .bind(account.as_str())
    .bind(&denomination_currency)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve account number: {error}")))?;
    if stored_currency != denomination_currency {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-8993e8f3af69",
            &[
                ("v0", account.to_string()),
                ("v1", stored_currency),
                ("v2", denomination_currency),
            ],
        ));
    }
    Ok(account_id)
}

pub(crate) async fn resolve_account_number_id(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    account: &AccountNumber,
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
           WHERE account.number = $1
             AND account.denomination_currency = $2
             AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    );
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
        .bind(account.to_string())
        .bind(&denomination_currency)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3e099d001491",
                &[
                    ("v0", format!("{}", account.to_string())),
                    ("v1", format!("{}", denomination_currency)),
                ],
            )
        })
}

/// Batch-resolves `(account_number, denomination_currency)` pairs in one query,
/// returning an error matching [`resolve_account_number_id`] for the first missing pair.
pub(crate) async fn resolve_account_number_ids(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    requests: &[(&AccountNumber, &str)],
) -> Result<HashMap<(String, String), i64>, Status> {
    if requests.is_empty() {
        return Ok(HashMap::new());
    }
    let mut normalized = Vec::with_capacity(requests.len());
    let mut numbers = Vec::with_capacity(requests.len());
    let mut currencies = Vec::with_capacity(requests.len());
    let mut seen = HashSet::with_capacity(requests.len());
    for &(account, currency) in requests {
        let denomination_currency = normalize_currency_code(currency)?;
        let number = account.to_string();
        if seen.insert((number.clone(), denomination_currency.clone())) {
            numbers.push(number.clone());
            currencies.push(denomination_currency.clone());
        }
        normalized.push((number, denomination_currency));
    }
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
        r#"SELECT account.number, account.denomination_currency, account.id
           FROM {} account
           JOIN {source} source
             ON source.{} = account.id AND source.deleted = FALSE
           JOIN UNNEST($1::TEXT[], $2::TEXT[]) AS requested(number, denomination_currency)
             ON account.number = requested.number
            AND account.denomination_currency = requested.denomination_currency
           WHERE account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    );
    let rows = sqlx::query_as::<_, (String, String, i64)>(sqlx::AssertSqlSafe(sql))
        .bind(&numbers)
        .bind(&currencies)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve accounts: {error}")))?;
    let mut resolved = HashMap::with_capacity(rows.len());
    for (number, denomination_currency, id) in rows {
        resolved.insert((number, denomination_currency), id);
    }
    for (number, denomination_currency) in normalized {
        if !resolved.contains_key(&(number.clone(), denomination_currency.clone())) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3e099d001491",
                &[
                    ("v0", number),
                    ("v1", denomination_currency),
                ],
            ));
        }
    }
    Ok(resolved)
}

/// The account at `account`, whatever its currency: the row takes its currency
/// from the account, not the other way round.
pub async fn resolve_external_account_id(
    db_pool: &PgPool,
    profile_name: &str,
    account: &str,
) -> Result<i64, Status> {
    let mut connection = db_pool.acquire().await.map_err(|error| {
        crate::error::internal(format!("Failed to resolve account: {error}"))
    })?;
    resolve_external_account_id_on(&mut connection, profile_name, account).await
}

/// [`resolve_external_account_id`] on `connection`, e.g. inside the
/// transaction that writes the row.
pub(crate) async fn resolve_external_account_id_on(
    connection: &mut sqlx::PgConnection,
    profile_name: &str,
    account: &str,
) -> Result<i64, Status> {
    let path = AccountNumber::parse(account).map_err(Status::invalid_argument)?;
    let accounts = resolve_account_tracking_relation(&mut *connection, profile_name).await?;
    let number = path.to_string();
    let (source_table, source_column) =
        crate::modules::accounting::account_source_for_profile(&mut *connection, profile_name)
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
           WHERE account.number = $1 AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(&number)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?;
    if let Some(account_id) = account_id {
        return Ok(account_id);
    }
    // What the client offers when it proposes creating this account.
    let currency = crate::catalog::repo::profiles::accounting_currency_by_name(
        &mut *connection,
        profile_name,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve accounting currency: {error}"))
    })?
    .flatten()
    .unwrap_or_default();
    Err(crate::tables_data::status::account_not_found(&number, "", &currency))
}

/// `account_id` names a live account of the chart.
pub(crate) async fn validate_account_id(
    connection: &mut sqlx::PgConnection,
    profile_name: &str,
    account_id: i64,
) -> Result<i64, Status> {
    let accounts = resolve_account_tracking_relation(&mut *connection, profile_name).await?;
    let (source_table, source_column) =
        crate::modules::accounting::account_source_for_profile(&mut *connection, profile_name)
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
    .fetch_optional(&mut *connection)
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
        r#"SELECT number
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

/// Stored account numbers for every account in the profile, keyed by id.
pub(crate) async fn load_account_numbers(
    connection: &mut sqlx::PgConnection,
    accounts: &super::relations::AccountTrackingRelation,
) -> Result<BTreeMap<i64, AccountNumber>, Status> {
    sqlx::query_as::<_, (i64, AccountNumber)>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, number
           FROM {}
           WHERE deleted = FALSE"#,
        accounts.table()
    )))
    .fetch_all(&mut *connection)
    .await
    .map(|rows| rows.into_iter().collect())
    .map_err(|error| crate::error::internal(format!("Failed to load account numbers: {error}")))
}
