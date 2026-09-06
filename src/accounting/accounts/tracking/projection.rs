use common::proto::komp_ac::accounting::{Account, EnsureAccountRequest};
use rust_decimal::Decimal;
use crate::column_types::money::{IsoMoney, add_money, money_from_decimal};
use sqlx::PgPool;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use tonic::Status;

use crate::accounting::accounts::AccountPath;
use crate::accounting::relations::{AccountingRelations, accounting_currency};
use crate::quantity_ledger::{
    PostQuantityEntry, QuantityChange, QuantityType, ledger::post_quantity_entry_in_transaction,
};
use crate::column_types::money::normalize_currency_code;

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
    side: String,
    amount: IsoMoney,
    state: JournalState,
}

// Debit and credit are consolidated totals. The subaccount columns retain the
// portion contributed by descendants, so direct activity is the difference
// between the consolidated and subaccount amounts.
const TRACKED_COLUMNS: [&str; 7] = [
    "debit",
    "credit",
    "subaccount_debit",
    "subaccount_credit",
    "closed",
    "open",
    "total",
];

pub(crate) async fn ensure_account_path(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    account: &AccountPath,
    denomination_currency: &str,
) -> Result<i64, Status> {
    let accounting_currency = accounting_currency(tx, accounting).await?;
    let denomination_currency = normalize_currency_code(denomination_currency)?;
    crate::exchange_rates::settings::require_enabled_currency(
        &mut **tx,
        accounting.profile_name(),
        crate::exchange_rates::CurrencyCode::from_stored_code(&denomination_currency)
            .map_err(|error| Status::invalid_argument(error.to_string()))?,
        false,
    ).await?;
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
                r#"INSERT INTO {} (segment, parent_account_id, denomination_currency)
                   VALUES ($1, $2, $3)
                   ON CONFLICT ON CONSTRAINT ledger_accounts_sibling_unique DO UPDATE
                   SET segment = EXCLUDED.segment
                   RETURNING id, denomination_currency"#,
                accounts.table()
            )),
        )
        .bind(segment)
        .bind(parent_account_id)
        .bind(currency)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve account path: {error}")))?;
        if stored_currency != *currency {
            return Err(Status::failed_precondition(format!(
                "Account '{}' already exists with denomination currency {}, not {}",
                account.segments()[..=index].join("/"),
                stored_currency,
                currency
            )));
        }
        parent_account_id = Some(account_id);
    }
    parent_account_id.ok_or_else(|| crate::error::internal("Validated account path was empty"))
}

pub async fn ensure_account(
    _db_pool: &PgPool,
    _request: EnsureAccountRequest,
) -> Result<Account, Status> {
    Err(Status::failed_precondition(
        "Accounts must be created as rows in the profile's dynamic ACCOUNT table",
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
    let paths = load_account_paths(&mut **tx, &accounts).await?;
    let ids = paths
        .into_iter()
        .filter_map(|(id, segments)| (segments == account.segments()).then_some(id))
        .collect::<Vec<_>>();
    let (source_table, source_column) = crate::accounting::account_source_for_profile(
        &mut **tx,
        accounting.profile_name(),
    )
    .await?
    .ok_or_else(|| Status::failed_precondition("The profile has no dynamic ACCOUNT table"))?;
    let source = format!(
        "{}.{}",
        quote_identifier(accounting.profile_name()),
        quote_identifier(&source_table),
    );
    let sql = format!(
        "SELECT account.id FROM {} account \
         JOIN {source} source ON source.{} = account.id AND source.deleted = FALSE \
         WHERE account.id = ANY($1) AND account.denomination_currency = $2 \
           AND account.deleted = FALSE",
        accounts.table(),
        quote_identifier(&source_column),
    );
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
        .bind(&ids)
        .bind(&denomination_currency)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?
        .ok_or_else(|| Status::failed_precondition(format!(
            "Account '{}' is not defined by an active dynamic ACCOUNT row for {}",
            account.as_external(), denomination_currency
        )))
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
    let paths = load_account_paths(db_pool, &accounts).await?;
    let existing_prefix = paths
        .values()
        .filter(|segments| {
            segments.len() < path.segments().len()
                && path.segments().starts_with(segments.as_slice())
        })
        .max_by_key(|segments| segments.len())
        .map(|segments| segments.join("/"))
        .unwrap_or_default();
    let ids = paths
        .into_iter()
        .filter_map(|(id, segments)| (segments == path.segments()).then_some(id))
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return Err(crate::tables_data::status::account_not_found(
            &path.as_external(),
            &existing_prefix,
            &denomination_currency,
        ));
    }
    let (source_table, source_column) = crate::accounting::account_source_for_profile(
        db_pool,
        profile_name,
    )
    .await?
    .ok_or_else(|| Status::failed_precondition("The profile has no dynamic ACCOUNT table"))?;
    let source = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(&source_table),
    );
    let account_id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "SELECT account.id FROM {} account \
         JOIN {source} source ON source.{} = account.id AND source.deleted = FALSE \
         WHERE account.id = ANY($1) AND account.denomination_currency = $2 \
           AND account.deleted = FALSE",
        accounts.table(),
        quote_identifier(&source_column),
    )))
    .bind(&ids)
    .bind(&denomination_currency)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to resolve account: {error}")))?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Account '{}' does not accept {}",
            path.as_external(),
            denomination_currency
        ))
    })?;
    Ok(account_id)
}

pub async fn external_account_for_id(
    db_pool: &PgPool,
    profile_name: &str,
    account_id: i64,
) -> Result<String, Status> {
    let accounts = resolve_account_tracking_relation(db_pool, profile_name).await?;
    let segments = load_account_paths(db_pool, &accounts)
        .await?
        .remove(&account_id)
        .ok_or_else(|| crate::error::internal(format!("Account {account_id} was not found")))?;
    AccountPath::from_segments(segments)
        .map(|path| path.as_external())
        .map_err(crate::error::internal)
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
    .map_err(|error| crate::error::internal(format!("Failed to load journal account lines: {error}")))?;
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
        r#"SELECT line.account_id, line.side, line.amount,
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
    .map_err(|error| crate::error::internal(format!("Failed to load account movements: {error}")))?;
    if lines.len() != line_ids.len() {
        return Err(crate::error::internal(
            "Not all journal lines were available for account tracking",
        ));
    }

    let currency = accounting_currency(tx, accounting).await?;
    let accounts = resolve_account_tracking_relation(&mut **tx, accounting.profile_name()).await?;
    let mut changes = BTreeMap::<i64, [IsoMoney; TRACKED_COLUMNS.len()]>::new();
    let mut denomination_changes = BTreeMap::<(i64, String), IsoMoney>::new();
    for row in lines {
        let original_amount = crate::column_types::stored_decimal::read_optional(&row, "original_amount")
            .map_err(row_error)?;
        let original_currency = row
            .try_get::<Option<String>, _>("original_currency")
            .map_err(row_error)?;
        let journal_currency: String = row.try_get("journal_currency").map_err(row_error)?;
        if journal_currency != currency {
            return Err(Status::data_loss("Account movement uses a different book currency"));
        }
        if original_amount.is_some() != original_currency.is_some() {
            return Err(Status::data_loss("Account movement has incomplete denomination money"));
        }
        let line = TrackedLine {
            account_id: row.try_get("account_id").map_err(row_error)?,
            side: row.try_get("side").map_err(row_error)?,
            amount: money_from_decimal(crate::column_types::stored_decimal::read(&row, "amount").map_err(row_error)?, &currency).map_err(crate::error::internal)?,
            state: if row.try_get::<bool, _>("closed").map_err(row_error)? {
                JournalState::Closed
            } else {
                JournalState::Open
            },
        };
        let account_ids = account_ids_leaf_to_root(tx, &accounts, line.account_id).await?;
        accumulate_line_mutation(&mut changes, &account_ids, &line, mutation)?;
        let denomination_amount = original_amount.unwrap_or(*line.amount.amount());
        let denomination_currency = original_currency.unwrap_or(journal_currency);
        let denomination_money = money_from_decimal(denomination_amount, &denomination_currency).map_err(crate::error::internal)?;
        let zero = IsoMoney::from_decimal(Decimal::ZERO, denomination_money.currency());
        accumulate_amount(
            denomination_changes.entry((line.account_id, denomination_currency)).or_insert(zero),
            signed_line_amount(&line.side, denomination_money, mutation)?,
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
    *total = add_money(*total, amount).map_err(Status::out_of_range)?;
    Ok(())
}

fn signed_line_amount(
    side: &str,
    amount: IsoMoney,
    mutation: LineMutation,
) -> Result<IsoMoney, Status> {
    let credit = match side {
        "debit" => false,
        "credit" => true,
        side => return Err(crate::error::internal(format!("Invalid journal line side '{side}'"))),
    };
    let reverse = matches!(mutation, LineMutation::Remove);
    Ok(if credit != reverse { amount.negated() } else { amount })
}

fn accumulate_line_mutation(
    changes: &mut BTreeMap<i64, [IsoMoney; TRACKED_COLUMNS.len()]>,
    account_ids: &[i64],
    line: &TrackedLine,
    mutation: LineMutation,
) -> Result<(), Status> {
    let signed_amount = signed_line_amount(&line.side, line.amount, mutation)?;
    let side_index = if line.side == "debit" { 0 } else { 1 };
    let side_amount = if matches!(mutation, LineMutation::Remove) { line.amount.negated() } else { line.amount };
    let state_index = match line.state {
        JournalState::Open => 5,
        JournalState::Closed => 4,
    };

    for (depth, account_id) in account_ids.iter().enumerate() {
        let account_changes = changes.entry(*account_id).or_insert([IsoMoney::from_decimal(Decimal::ZERO, line.amount.currency()); TRACKED_COLUMNS.len()]);
        accumulate_amount(&mut account_changes[side_index], side_amount)?;
        if depth > 0 {
            accumulate_amount(&mut account_changes[side_index + 2], side_amount)?;
        }
        accumulate_amount(&mut account_changes[state_index], signed_amount)?;
        accumulate_amount(&mut account_changes[6], signed_amount)?;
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
        r#"SELECT account_id, side, amount
           FROM {}
           WHERE journal_entry_id = $1 AND deleted = FALSE
           ORDER BY id"#,
        accounting.journal_lines()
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
    let mut changes = BTreeMap::<i64, (IsoMoney, IsoMoney)>::new();

    for row in rows {
        let account_id: i64 = row.try_get("account_id").map_err(row_error)?;
        let side: String = row.try_get("side").map_err(row_error)?;
        let amount = money_from_decimal(crate::column_types::stored_decimal::read(&row, "amount").map_err(row_error)?, &currency).map_err(crate::error::internal)?;
        let signed_amount = match side.as_str() {
            "debit" => amount,
            "credit" => amount.negated(),
            side => {
                return Err(crate::error::internal(format!(
                    "Invalid journal line side '{side}'"
                )));
            }
        };
        for account_id in account_ids_leaf_to_root(tx, &accounts, account_id).await? {
            let zero = IsoMoney::from_decimal(Decimal::ZERO, amount.currency());
            let account_changes = changes.entry(account_id).or_insert((zero, zero));
            accumulate_amount(&mut account_changes.0, signed_amount.negated())?;
            accumulate_amount(&mut account_changes.1, signed_amount)?;
        }
    }
    for (account_id, (from_change, to_change)) in changes {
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
    changes: BTreeMap<i64, [IsoMoney; TRACKED_COLUMNS.len()]>,
) -> Result<(), Status> {
    for (account_id, account_changes) in changes {
        for (column, amount) in TRACKED_COLUMNS.into_iter().zip(account_changes) {
            post_account_change(tx, accounts, account_id, column, amount, currency).await?;
        }
    }
    Ok(())
}

/// Root-to-leaf segments for every account in the profile, keyed by id.
///
/// Read paths address accounts by id; this rebuilds the display path for them
/// in one pass. A chart of accounts is small enough to resolve in memory, which
/// keeps the parent walk in Rust instead of a recursive CTE at each call site.
pub(crate) async fn load_account_paths<'e, E>(
    executor: E,
    accounts: &super::relations::AccountTrackingRelation,
) -> Result<BTreeMap<i64, Vec<String>>, Status>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id, segment, parent_account_id FROM {} WHERE deleted = FALSE",
        accounts.table()
    )))
    .fetch_all(executor)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load account hierarchy: {error}")))?;

    let mut nodes = BTreeMap::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(row_error)?;
        let segment: String = row.try_get("segment").map_err(row_error)?;
        let parent_account_id: Option<i64> = row.try_get("parent_account_id").map_err(row_error)?;
        nodes.insert(id, (segment, parent_account_id));
    }

    let mut paths = BTreeMap::new();
    for &id in nodes.keys() {
        let mut segments = Vec::new();
        let mut visited = BTreeSet::new();
        let mut current = Some(id);
        while let Some(node_id) = current {
            if !visited.insert(node_id) {
                return Err(crate::error::internal(
                    "Stored account hierarchy contains a cycle",
                ));
            }
            let (segment, parent_account_id) = nodes
                .get(&node_id)
                .ok_or_else(|| crate::error::internal(format!("Account {node_id} was not found")))?;
            segments.push(segment.clone());
            current = *parent_account_id;
        }
        segments.reverse();
        paths.insert(id, segments);
    }
    Ok(paths)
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
        return Err(Status::data_loss("Account update currency mismatch"));
    }
    if amount.is_zero() {
        return Ok(());
    }
    let change = if amount.amount().is_sign_positive() {
        QuantityChange::Add(*amount.amount())
    } else {
        QuantityChange::Subtract(-*amount.amount())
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
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET {} = $2 WHERE id = $1",
        accounts.table(),
        quote_identifier(column)
    )))
    .bind(account_id)
    .bind(balance)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to update account {column}: {error}")))?;
    Ok(())
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read account movement: {error}"))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rust_decimal::Decimal;
    use crate::column_types::money::IsoMoney;

    fn amount(value: i64) -> IsoMoney { IsoMoney::from_decimal(Decimal::from(value), rusty_money::iso::EUR) }

    use super::{
        JournalState, LineMutation, TRACKED_COLUMNS, TrackedLine, accumulate_line_mutation,
        signed_line_amount,
    };

    #[test]
    fn denomination_movement_uses_side_and_mutation_signs() {
        let money = amount(2500);

        assert_eq!(
            signed_line_amount("debit", money, LineMutation::Add).unwrap(),
            money
        );
        assert_eq!(
            signed_line_amount("credit", money, LineMutation::Add).unwrap(),
            money.negated()
        );
        assert_eq!(
            signed_line_amount("debit", money, LineMutation::Remove).unwrap(),
            money.negated()
        );
    }

    #[test]
    fn debit_movement_marks_ancestor_amounts_as_subaccount_activity() {
        let mut changes = BTreeMap::<i64, [IsoMoney; TRACKED_COLUMNS.len()]>::new();
        accumulate_line_mutation(
            &mut changes,
            &[3, 2, 1],
            &TrackedLine {
                account_id: 3,
                side: "debit".to_string(),
                amount: amount(100),
                state: JournalState::Open,
            },
            LineMutation::Add,
        )
        .unwrap();

        assert_eq!(changes.len(), 3);
        assert_eq!(
            changes[&3],
            [
                amount(100),
                amount(0),
                amount(0),
                amount(0),
                amount(0),
                amount(100),
                amount(100),
            ]
        );
        for account_id in [1, 2] {
            assert_eq!(changes[&account_id][0], amount(100));
            assert_eq!(changes[&account_id][2], amount(100));
            assert_eq!(changes[&account_id][5], amount(100));
            assert_eq!(changes[&account_id][6], amount(100));
        }
    }

    #[test]
    fn removing_credit_reverses_every_account_level() {
        let mut changes = BTreeMap::<i64, [IsoMoney; TRACKED_COLUMNS.len()]>::new();
        accumulate_line_mutation(
            &mut changes,
            &[2, 1],
            &TrackedLine {
                account_id: 2,
                side: "credit".to_string(),
                amount: amount(40),
                state: JournalState::Open,
            },
            LineMutation::Remove,
        )
        .unwrap();

        for account_id in [1, 2] {
            assert_eq!(changes[&account_id][1], amount(-40));
            assert_eq!(changes[&account_id][5], amount(40));
            assert_eq!(changes[&account_id][6], amount(40));
        }
        assert_eq!(changes[&2][3], amount(0));
        assert_eq!(changes[&1][3], amount(-40));
    }
    #[test]
    fn account_tracking_rejects_precision_loss_and_currency_mismatch() {
        let mut total = IsoMoney::from_decimal(Decimal::from_str_exact("792281625142643375935439503.35").unwrap(), rusty_money::iso::EUR);
        let original = total;
        let cent = IsoMoney::from_decimal(Decimal::new(1, 2), rusty_money::iso::EUR);
        assert!(super::accumulate_amount(&mut total, cent).is_err());
        assert_eq!(total, original);
        let usd = IsoMoney::from_decimal(Decimal::ONE, rusty_money::iso::USD);
        assert!(super::accumulate_amount(&mut total, usd).is_err());
        assert_eq!(total, original);
    }

}
