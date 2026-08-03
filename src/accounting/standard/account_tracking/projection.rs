use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use std::collections::BTreeMap;
use tonic::Status;

use super::super::relations::{AccountingRelations, accounting_currency};
use crate::quantity_ledger::{
    PostQuantityEntry, QuantityChange, QuantityType, ledger::post_quantity_entry_in_transaction,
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
    account_code: String,
    side: String,
    amount: Decimal,
    state: JournalState,
}

const TRACKED_COLUMNS: [&str; 5] = ["debit", "credit", "closed", "open", "total"];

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
    .map_err(|error| Status::internal(format!("Failed to load journal account lines: {error}")))?;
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
        r#"SELECT line.account_code, line.side, line.amount,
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
    .map_err(|error| Status::internal(format!("Failed to load account movements: {error}")))?;
    if lines.len() != line_ids.len() {
        return Err(Status::internal(
            "Not all journal lines were available for account tracking",
        ));
    }

    let currency = accounting_currency(tx, accounting).await?;
    let accounts = resolve_account_tracking_relation(tx, accounting.profile_name()).await?;
    let mut changes = BTreeMap::<String, [Decimal; TRACKED_COLUMNS.len()]>::new();
    for row in lines {
        let line = TrackedLine {
            account_code: row.try_get("account_code").map_err(row_error)?,
            side: row.try_get("side").map_err(row_error)?,
            amount: row.try_get("amount").map_err(row_error)?,
            state: if row.try_get::<bool, _>("closed").map_err(row_error)? {
                JournalState::Closed
            } else {
                JournalState::Open
            },
        };
        accumulate_line_mutation(&mut changes, &line, mutation)?;
    }
    post_account_changes(tx, &accounts, &currency, changes).await
}

fn accumulate_line_mutation(
    changes: &mut BTreeMap<String, [Decimal; TRACKED_COLUMNS.len()]>,
    line: &TrackedLine,
    mutation: LineMutation,
) -> Result<(), Status> {
    let side_sign = match line.side.as_str() {
        "debit" => Decimal::ONE,
        "credit" => -Decimal::ONE,
        side => return Err(Status::internal(format!("Invalid journal line side '{side}'"))),
    };
    let mutation_sign = match mutation {
        LineMutation::Add => Decimal::ONE,
        LineMutation::Remove => -Decimal::ONE,
    };
    let signed_amount = line.amount * side_sign * mutation_sign;
    let side_index = if side_sign.is_sign_positive() {
        0
    } else {
        1
    };
    let side_amount = line.amount * mutation_sign;
    let state_index = match line.state {
        JournalState::Open => 3,
        JournalState::Closed => 2,
    };

    for account_code in account_code_and_parents(&line.account_code) {
        let account_changes = changes.entry(account_code.to_string()).or_default();
        account_changes[side_index] += side_amount;
        account_changes[state_index] += signed_amount;
        account_changes[4] += signed_amount;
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
        r#"SELECT account_code, side, amount
           FROM {}
           WHERE journal_entry_id = $1 AND deleted = FALSE
           ORDER BY id"#,
        accounting.journal_lines()
    )))
    .bind(journal_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load journal state movements: {error}")))?;
    let currency = accounting_currency(tx, accounting).await?;
    let accounts = resolve_account_tracking_relation(tx, accounting.profile_name()).await?;
    let (from_column, to_column) = match from {
        JournalState::Open => ("open", "closed"),
        JournalState::Closed => ("closed", "open"),
    };
    let mut changes = BTreeMap::<String, (Decimal, Decimal)>::new();

    for row in rows {
        let account_code: String = row.try_get("account_code").map_err(row_error)?;
        let side: String = row.try_get("side").map_err(row_error)?;
        let amount: Decimal = row.try_get("amount").map_err(row_error)?;
        let signed_amount = match side.as_str() {
            "debit" => amount,
            "credit" => -amount,
            side => return Err(Status::internal(format!("Invalid journal line side '{side}'"))),
        };
        for account_code in account_code_and_parents(&account_code) {
            let account_changes = changes.entry(account_code.to_string()).or_default();
            account_changes.0 -= signed_amount;
            account_changes.1 += signed_amount;
        }
    }
    for (account_code, (from_change, to_change)) in changes {
        let account_id = ensure_account(tx, &accounts, &account_code, &currency).await?;
        post_account_change(
            tx,
            &accounts,
            account_id,
            from_column,
            from_change,
            &currency,
        )
        .await?;
        post_account_change(
            tx,
            &accounts,
            account_id,
            to_column,
            to_change,
            &currency,
        )
        .await?;
    }
    Ok(())
}

async fn post_account_changes(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    currency: &str,
    changes: BTreeMap<String, [Decimal; TRACKED_COLUMNS.len()]>,
) -> Result<(), Status> {
    for (account_code, account_changes) in changes {
        let account_id = ensure_account(tx, accounts, &account_code, currency).await?;
        for (column, amount) in TRACKED_COLUMNS.into_iter().zip(account_changes) {
            post_account_change(tx, accounts, account_id, column, amount, currency).await?;
        }
    }
    Ok(())
}

async fn ensure_account(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    account_code: &str,
    currency: &str,
) -> Result<i64, Status> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"INSERT INTO {} (account, currency)
           VALUES ($1, $2)
           ON CONFLICT (account, currency) DO NOTHING"#,
        accounts.table()
    )))
    .bind(account_code)
    .bind(currency)
    .execute(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to create tracked account: {error}")))?;
    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        r#"SELECT id FROM {}
           WHERE account = $1 AND currency = $2
           FOR UPDATE"#,
        accounts.table()
    )))
    .bind(account_code)
    .bind(currency)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock tracked account: {error}")))
}

async fn post_account_change(
    tx: &mut Transaction<'_, Postgres>,
    accounts: &super::relations::AccountTrackingRelation,
    account_id: i64,
    column: &str,
    amount: Decimal,
    currency: &str,
) -> Result<(), Status> {
    if amount.is_zero() {
        return Ok(());
    }
    let change = if amount.is_sign_positive() {
        QuantityChange::Add(amount)
    } else {
        QuantityChange::Subtract(-amount)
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
    .map_err(|error| Status::internal(format!("Failed to update account {column}: {error}")))?;
    Ok(())
}

fn account_code_and_parents(account_code: &str) -> Vec<&str> {
    let mut hierarchy = vec![account_code];
    let mut parent = account_code;
    while let Some((prefix, _)) = parent.rsplit_once('/') {
        if prefix.is_empty() {
            break;
        }
        hierarchy.push(prefix);
        parent = prefix;
    }
    hierarchy
}

fn row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read account movement: {error}"))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rust_decimal::Decimal;

    use super::{
        JournalState, LineMutation, TRACKED_COLUMNS, TrackedLine, account_code_and_parents,
        accumulate_line_mutation,
    };

    #[test]
    fn analytic_account_includes_its_synthetic_account() {
        assert_eq!(account_code_and_parents("311/105"), ["311/105", "311"]);
    }

    #[test]
    fn nested_analytic_account_includes_every_parent() {
        assert_eq!(
            account_code_and_parents("311/105/01"),
            ["311/105/01", "311/105", "311"]
        );
    }

    #[test]
    fn synthetic_account_has_no_additional_parent() {
        assert_eq!(account_code_and_parents("311"), ["311"]);
    }

    #[test]
    fn debit_movement_is_pushed_to_every_account_level() {
        let mut changes = BTreeMap::<String, [Decimal; TRACKED_COLUMNS.len()]>::new();
        accumulate_line_mutation(
            &mut changes,
            &TrackedLine {
                account_code: "311/105/11".to_string(),
                side: "debit".to_string(),
                amount: Decimal::new(100, 0),
                state: JournalState::Open,
            },
            LineMutation::Add,
        )
        .unwrap();

        assert_eq!(changes.len(), 3);
        for account_code in ["311", "311/105", "311/105/11"] {
            assert_eq!(
                changes[account_code],
                [
                    Decimal::new(100, 0),
                    Decimal::ZERO,
                    Decimal::ZERO,
                    Decimal::new(100, 0),
                    Decimal::new(100, 0),
                ]
            );
        }
    }

    #[test]
    fn removing_credit_reverses_every_account_level() {
        let mut changes = BTreeMap::<String, [Decimal; TRACKED_COLUMNS.len()]>::new();
        accumulate_line_mutation(
            &mut changes,
            &TrackedLine {
                account_code: "321/001".to_string(),
                side: "credit".to_string(),
                amount: Decimal::new(40, 0),
                state: JournalState::Open,
            },
            LineMutation::Remove,
        )
        .unwrap();

        for account_code in ["321", "321/001"] {
            assert_eq!(changes[account_code][1], Decimal::new(-40, 0));
            assert_eq!(changes[account_code][3], Decimal::new(40, 0));
            assert_eq!(changes[account_code][4], Decimal::new(40, 0));
        }
    }
}
