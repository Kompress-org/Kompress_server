use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::money::IsoMoney;
use crate::column_types::stored_money::{read_money_in_currency, read_optional_money_pair};
use common::proto::komp_ac::accounting::{Account, EnsureAccountRequest};
use rust_decimal::Decimal;
use sqlx::PgPool;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use crate::column_types::money::normalize_currency_code;
use crate::modules::accounting::AccountSide;
use crate::modules::accounting::accounts::AccountPath;
use crate::modules::accounting::relations::{AccountingRelations, accounting_currency};
use crate::quantity_ledger::{
    PostQuantityEntry, QuantityAmount, QuantityChange, QuantityType,
    ledger::post_quantity_entry_in_transaction,
};

use super::relations::resolve_account_tracking_relation;

#[derive(Clone, Copy)]
enum LineMutation {
    Add,
    Remove,
}

#[derive(Clone, Copy)]
enum JournalState {
    Open,
    Closed,
}

struct TrackedLine {
    account_id: i64,
    side: AccountSide,
    amount: IsoMoney,
    state: JournalState,
}

struct JournalStateChanges {
    from_change: IsoMoney,
    to_change: IsoMoney,
}

// Debit and credit are consolidated totals. The subaccount columns retain the
// portion contributed by descendants, so direct activity is the difference
// between the consolidated and subaccount amounts.
#[derive(Debug, PartialEq, Eq)]
struct AccountChanges {
    debit: IsoMoney,
    credit: IsoMoney,
    subaccount_debit: IsoMoney,
    subaccount_credit: IsoMoney,
    closed: IsoMoney,
    open: IsoMoney,
    total: IsoMoney,
}

impl AccountChanges {
    fn zero(currency: &'static rusty_money::iso::Currency) -> Self {
        let zero = IsoMoney::from_decimal(Decimal::ZERO, currency);
        Self {
            debit: zero,
            credit: zero,
            subaccount_debit: zero,
            subaccount_credit: zero,
            closed: zero,
            open: zero,
            total: zero,
        }
    }

    fn into_columns(self) -> [(&'static str, IsoMoney); 7] {
        [
            ("debit", self.debit),
            ("credit", self.credit),
            ("subaccount_debit", self.subaccount_debit),
            ("subaccount_credit", self.subaccount_credit),
            ("closed", self.closed),
            ("open", self.open),
            ("total", self.total),
        ]
    }
}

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

pub async fn resolve_external_account_id(
    db_pool: &PgPool,
    profile_name: &str,
    account: &str,
    denomination_currency: &str,
) -> Result<i64, Status> {
    let path = AccountPath::parse(account).map_err(Status::invalid_argument)?;
    let denomination_currency = normalize_currency_code(denomination_currency)?;
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;
    let full_path = path.as_external();
    let paths = load_account_full_paths(db_pool, &accounts).await?;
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
        return Err(crate::tables_data::status::account_not_found(
            &full_path,
            &existing_prefix,
            &denomination_currency,
        ));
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
           WHERE account.full_path = $1
             AND account.denomination_currency = $2
             AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(&full_path)
    .bind(&denomination_currency)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-ae889866622b",
            &[
                ("v0", format!("{}", path.as_external())),
                ("v1", format!("{}", denomination_currency)),
            ],
        )
    })?;
    Ok(account_id)
}

pub(crate) async fn validate_account_id(
    db_pool: &PgPool,
    profile_name: &str,
    account_id: i64,
    denomination_currency: &str,
) -> Result<i64, Status> {
    let currency = normalize_currency_code(denomination_currency)?;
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
    let stored_currency = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT account.denomination_currency
           FROM {} account
           JOIN {source} source ON source.{} = account.id AND source.deleted = FALSE
           WHERE account.id = $1 AND account.deleted = FALSE"#,
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(account_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to validate account ID: {error}")))?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-d60356a35aa8",
            &[
                ("v0", format!("{}", account_id)),
                ("v1", format!("{}", profile_name)),
            ],
        )
    })?;
    if stored_currency != currency {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-3caa921587f6",
            &[
                ("v0", format!("{}", account_id)),
                ("v1", format!("{}", currency)),
            ],
        ));
    }
    Ok(account_id)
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

pub(crate) async fn record_inserted_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    line_ids: &[i64],
) -> Result<(), Status> {
    apply_journal_lines(tx, accounting, line_ids, LineMutation::Add).await
}

pub(crate) async fn record_removed_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    line_ids: &[i64],
) -> Result<(), Status> {
    apply_journal_lines(tx, accounting, line_ids, LineMutation::Remove).await
}

pub(crate) async fn record_existing_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    let line_ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id
           FROM {}
           WHERE journal_entry_id = $1 AND deleted = FALSE
           ORDER BY id"#,
        accounting.journal_lines()
    )))
    .bind(journal_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load journal account lines: {error}"))
    })?;
    record_inserted_journal_lines(tx, accounting, &line_ids).await
}

pub(crate) async fn record_journal_closed(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    transfer_journal_state(tx, accounting, journal_id, JournalState::Open).await
}

pub(crate) async fn record_journal_reopened(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    transfer_journal_state(tx, accounting, journal_id, JournalState::Closed).await
}

async fn apply_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    line_ids: &[i64],
    mutation: LineMutation,
) -> Result<(), Status> {
    if line_ids.is_empty() {
        return Ok(());
    }
    let lines = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id, line.side, line.amount,
                  line.original_amount, line.original_currency,
                  journal.currency AS journal_currency,
                  journal.closed_at IS NOT NULL AS closed
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE line.id = ANY($1)
           ORDER BY line.id"#,
        accounting.journal_lines(),
        accounting.general_ledger()
    )))
    .bind(line_ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load account movements: {error}"))
    })?;
    if lines.len() != line_ids.len() {
        return Err(crate::error::internal(
            "Not all journal lines were available for account tracking",
        ));
    }

    let currency = accounting_currency(tx, accounting).await?;
    let accounts = resolve_account_tracking_relation(&mut **tx, accounting.profile_name()).await?;
    let mut changes = BTreeMap::<i64, AccountChanges>::new();
    let mut denomination_changes = BTreeMap::<(i64, String), IsoMoney>::new();
    for row in lines {
        let original_money =
            read_optional_money_pair(&row, "original_amount", "original_currency")?;
        let line = TrackedLine {
            account_id: row.try_get("account_id").map_err(row_error)?,
            side: read_account_side(&row)?,
            amount: read_money_in_currency(&row, "amount", "journal_currency", &currency)?,
            state: if row.try_get::<bool, _>("closed").map_err(row_error)? {
                JournalState::Closed
            } else {
                JournalState::Open
            },
        };
        let account_ids = account_ids_leaf_to_root(tx, &accounts, line.account_id).await?;
        accumulate_line_mutation(&mut changes, &account_ids, &line, mutation)?;
        let denomination_money = original_money.unwrap_or(line.amount);
        let denomination_currency = denomination_money.currency().iso_alpha_code.to_string();
        let zero = IsoMoney::from_decimal(Decimal::ZERO, denomination_money.currency());
        accumulate_amount(
            denomination_changes
                .entry((line.account_id, denomination_currency))
                .or_insert(zero),
            signed_line_amount(line.side, denomination_money, mutation),
        )?;
    }
    post_account_changes(tx, &accounts, &currency, changes).await?;
    for ((account_id, denomination_currency), amount) in denomination_changes {
        post_account_change(
            tx,
            &accounts,
            account_id,
            "denomination_balance",
            amount,
            &denomination_currency,
        )
        .await?;
    }
    Ok(())
}

fn accumulate_amount(total: &mut IsoMoney, amount: IsoMoney) -> Result<(), Status> {
    *total = (*total).add(amount).map_err(crate::error::money)?;
    Ok(())
}

fn read_account_side(row: &sqlx::postgres::PgRow) -> Result<AccountSide, Status> {
    row.try_get::<String, _>("side")
        .map_err(row_error)?
        .parse()
        .map_err(crate::error::internal)
}

fn signed_line_amount(side: AccountSide, amount: IsoMoney, mutation: LineMutation) -> IsoMoney {
    match (side, mutation) {
        (AccountSide::Debit, LineMutation::Add) | (AccountSide::Credit, LineMutation::Remove) => {
            amount
        }
        (AccountSide::Credit, LineMutation::Add) | (AccountSide::Debit, LineMutation::Remove) => {
            -amount
        }
    }
}

fn accumulate_line_mutation(
    changes: &mut BTreeMap<i64, AccountChanges>,
    account_ids: &[i64],
    line: &TrackedLine,
    mutation: LineMutation,
) -> Result<(), Status> {
    let signed_amount = signed_line_amount(line.side, line.amount, mutation);
    let side_amount = if matches!(mutation, LineMutation::Remove) {
        -line.amount
    } else {
        line.amount
    };

    for (depth, account_id) in account_ids.iter().enumerate() {
        let account_changes = changes
            .entry(*account_id)
            .or_insert_with(|| AccountChanges::zero(line.amount.currency()));
        let (side_total, subaccount_total) = match line.side {
            AccountSide::Debit => (
                &mut account_changes.debit,
                &mut account_changes.subaccount_debit,
            ),
            AccountSide::Credit => (
                &mut account_changes.credit,
                &mut account_changes.subaccount_credit,
            ),
        };
        accumulate_amount(side_total, side_amount)?;
        if depth > 0 {
            accumulate_amount(subaccount_total, side_amount)?;
        }
        let state_total = match line.state {
            JournalState::Open => &mut account_changes.open,
            JournalState::Closed => &mut account_changes.closed,
        };
        accumulate_amount(state_total, signed_amount)?;
        accumulate_amount(&mut account_changes.total, signed_amount)?;
    }
    Ok(())
}

async fn transfer_journal_state(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    journal_id: i64,
    from: JournalState,
) -> Result<(), Status> {
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT line.account_ref AS account_id, line.side, line.amount, journal.currency AS journal_currency
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE line.journal_entry_id = $1 AND line.deleted = FALSE
           ORDER BY line.id"#,
        accounting.journal_lines(),
        accounting.general_ledger()
    )))
    .bind(journal_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load journal state movements: {error}"))
    })?;
    let currency = accounting_currency(tx, accounting).await?;
    let accounts = resolve_account_tracking_relation(&mut **tx, accounting.profile_name()).await?;
    let (from_column, to_column) = match from {
        JournalState::Open => ("open", "closed"),
        JournalState::Closed => ("closed", "open"),
    };
    let mut changes = BTreeMap::<i64, JournalStateChanges>::new();

    for row in rows {
        let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
        let side = read_account_side(&row)?;
        let amount = read_money_in_currency(&row, "amount", "journal_currency", &currency)?;
        let signed_amount = signed_line_amount(side, amount, LineMutation::Add);
        for account_id in account_ids_leaf_to_root(tx, &accounts, account_id).await? {
            let zero = IsoMoney::from_decimal(Decimal::ZERO, amount.currency());
            let account_changes = changes.entry(account_id).or_insert(JournalStateChanges {
                from_change: zero,
                to_change: zero,
            });
            accumulate_amount(&mut account_changes.from_change, -signed_amount)?;
            accumulate_amount(&mut account_changes.to_change, signed_amount)?;
        }
    }
    for (
        account_id,
        JournalStateChanges {
            from_change,
            to_change,
        },
    ) in changes
    {
        post_account_change(
            tx,
            &accounts,
            account_id,
            from_column,
            from_change,
            &currency,
        )
        .await?;
        post_account_change(tx, &accounts, account_id, to_column, to_change, &currency).await?;
    }
    Ok(())
}

async fn post_account_changes(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    currency: &str,
    changes: BTreeMap<i64, AccountChanges>,
) -> Result<(), Status> {
    for (account_id, account_changes) in changes {
        for (column, amount) in account_changes.into_columns() {
            post_account_change(tx, accounts, account_id, column, amount, currency).await?;
        }
    }
    Ok(())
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

async fn account_ids_leaf_to_root(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    leaf_account_id: i64,
) -> Result<Vec<i64>, Status> {
    let mut hierarchy = Vec::new();
    let mut visited = BTreeSet::new();
    let mut account_id = Some(leaf_account_id);
    while let Some(current_id) = account_id {
        if !visited.insert(current_id) {
            return Err(crate::error::internal(
                "Stored account hierarchy contains a cycle",
            ));
        }
        hierarchy.push(current_id);
        account_id = sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(format!(
            "SELECT parent_account_id FROM {} WHERE id = $1",
            accounts.table()
        )))
        .bind(current_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load account parent: {error}")))?
        .ok_or_else(|| crate::error::internal(format!("Account {current_id} was not found")))?;
    }
    Ok(hierarchy)
}

async fn post_account_change(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    account_id: i64,
    column: &str,
    amount: IsoMoney,
    currency: &str,
) -> Result<(), Status> {
    if amount.currency().iso_alpha_code != currency {
        return Err(crate::error::data_loss("Account update currency mismatch"));
    }
    if amount.is_zero() {
        return Ok(());
    }
    let change = if amount.is_positive() {
        QuantityChange::Add(QuantityAmount::Money(amount))
    } else {
        QuantityChange::Subtract(QuantityAmount::Money(-amount))
    };
    let balance = post_quantity_entry_in_transaction(
        tx,
        PostQuantityEntry {
            profile_name: accounts.profile_name().to_string(),
            name: format!("accounts:{account_id}:{column}"),
            quantity_type: QuantityType::Money,
            unit: currency.to_string(),
            change,
        },
    )
    .await?
    .balance;
    let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET {} = $2 WHERE schema_id = {profile_id} AND id = $1",
        accounts.storage(),
        quote_identifier(column),
        profile_id = accounts.schema_id()
    )))
    .bind(account_id)
    .bind(balance.storage_amount())
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to update account {column}: {error}"))
    })?;
    if updated.rows_affected() != 1 {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-17f450c97ece",
        ));
    }
    Ok(())
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read account movement: {error}"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::column_types::money::IsoMoney;
    use rust_decimal::Decimal;

    fn amount(value: i64) -> IsoMoney {
        IsoMoney::from_decimal(Decimal::from(value), rusty_money::iso::EUR)
    }

    use super::{
        AccountChanges, AccountSide, JournalState, LineMutation, TrackedLine,
        accumulate_line_mutation, signed_line_amount,
    };

    #[test]
    fn denomination_movement_uses_side_and_mutation_signs() {
        for money in [amount(2500), amount(-2500), amount(0)] {
            assert_eq!(
                signed_line_amount(AccountSide::Debit, money, LineMutation::Add),
                money
            );
            assert_eq!(
                signed_line_amount(AccountSide::Credit, money, LineMutation::Add),
                -money
            );
            assert_eq!(
                signed_line_amount(AccountSide::Debit, money, LineMutation::Remove),
                -money
            );
            assert_eq!(
                signed_line_amount(AccountSide::Credit, money, LineMutation::Remove),
                money
            );
        }
    }

    #[test]
    fn debit_movement_marks_ancestor_amounts_as_subaccount_activity() {
        let mut changes = BTreeMap::<i64, AccountChanges>::new();
        accumulate_line_mutation(
            &mut changes,
            &[3, 2, 1],
            &TrackedLine {
                account_id: 3,
                side: AccountSide::Debit,
                amount: amount(100),
                state: JournalState::Open,
            },
            LineMutation::Add,
        )
        .unwrap();

        assert_eq!(changes.len(), 3);
        assert_eq!(
            changes[&3],
            AccountChanges {
                debit: amount(100),
                open: amount(100),
                total: amount(100),
                ..AccountChanges::zero(rusty_money::iso::EUR)
            }
        );
        for account_id in [1, 2] {
            assert_eq!(changes[&account_id].debit, amount(100));
            assert_eq!(changes[&account_id].subaccount_debit, amount(100));
            assert_eq!(changes[&account_id].open, amount(100));
            assert_eq!(changes[&account_id].total, amount(100));
        }
    }

    #[test]
    fn removing_credit_reverses_every_account_level() {
        let mut changes = BTreeMap::<i64, AccountChanges>::new();
        accumulate_line_mutation(
            &mut changes,
            &[2, 1],
            &TrackedLine {
                account_id: 2,
                side: AccountSide::Credit,
                amount: amount(40),
                state: JournalState::Open,
            },
            LineMutation::Remove,
        )
        .unwrap();

        for account_id in [1, 2] {
            assert_eq!(changes[&account_id].credit, amount(-40));
            assert_eq!(changes[&account_id].open, amount(40));
            assert_eq!(changes[&account_id].total, amount(40));
        }
        assert_eq!(changes[&2].subaccount_credit, amount(0));
        assert_eq!(changes[&1].subaccount_credit, amount(-40));
    }
    #[test]
    fn closed_credit_updates_named_columns_and_removal_cancels_it() {
        let line = TrackedLine {
            account_id: 2,
            side: AccountSide::Credit,
            amount: amount(40),
            state: JournalState::Closed,
        };
        let mut changes = BTreeMap::new();
        accumulate_line_mutation(&mut changes, &[2, 1], &line, LineMutation::Add).unwrap();
        let mut posted = BTreeMap::new();
        for (account_id, change) in changes {
            posted.insert(
                account_id,
                change
                    .into_columns()
                    .into_iter()
                    .collect::<BTreeMap<_, _>>(),
            );
        }
        for account_id in [2, 1] {
            let columns = &posted[&account_id];
            assert_eq!(columns.len(), 7);
            assert_eq!(columns["debit"], amount(0));
            assert_eq!(columns["credit"], amount(40));
            assert_eq!(columns["subaccount_debit"], amount(0));
            assert_eq!(
                columns["subaccount_credit"],
                amount(if account_id == 1 { 40 } else { 0 })
            );
            assert_eq!(columns["open"], amount(0));
            assert_eq!(columns["closed"], amount(-40));
            assert_eq!(columns["total"], amount(-40));
        }
        let mut changes = BTreeMap::new();
        accumulate_line_mutation(&mut changes, &[2, 1], &line, LineMutation::Add).unwrap();
        accumulate_line_mutation(&mut changes, &[2, 1], &line, LineMutation::Remove).unwrap();
        for change in changes.into_values() {
            assert_eq!(change, AccountChanges::zero(rusty_money::iso::EUR));
        }
    }

    #[test]
    fn account_tracking_uses_decimal_precision_and_rejects_currency_mismatch() {
        let mut total = IsoMoney::from_decimal(
            Decimal::from_str_exact("792281625142643375935439503.35").unwrap(),
            rusty_money::iso::EUR,
        );
        let cent = IsoMoney::from_decimal(Decimal::new(1, 2), rusty_money::iso::EUR);
        super::accumulate_amount(&mut total, cent).unwrap();
        assert_eq!(*total.amount(), Decimal::from_str_exact("792281625142643375935439503.4").unwrap());
        let rounded = total;
        let usd = IsoMoney::from_decimal(Decimal::ONE, rusty_money::iso::USD);
        assert!(super::accumulate_amount(&mut total, usd).is_err());
        assert_eq!(total, rounded);
    }
}
