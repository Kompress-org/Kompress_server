use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::accounting::relations::AccountingRelations;
use crate::quantity_ledger::{
    PostQuantityEntry, QuantityChange, QuantityType,
    ledger::post_quantity_entry_in_transaction,
};

use super::relations::resolve_account_tracking_relation;

const TRACKED_COLUMNS: [&str; 5] = ["debit", "credit", "locked", "unlocked", "total"];

pub(crate) async fn refresh_journal_accounts(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    journal_id: i64,
) -> Result<(), Status> {
    let accounts = resolve_account_tracking_relation(tx, accounting.profile_name()).await?;
    let currency = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "SELECT currency FROM {} WHERE id = $1",
        accounting.general_ledger()
    )))
    .bind(journal_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load tracked journal currency: {error}")))?
    .ok_or_else(|| Status::not_found(format!("Journal {journal_id} was not found")))?;
    let account_codes = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        r#"SELECT DISTINCT account_code
           FROM {}
           WHERE journal_entry_id = $1
           ORDER BY account_code"#,
        accounting.journal_lines()
    )))
    .bind(journal_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load affected accounts: {error}")))?;

    for account_code in account_codes {
        refresh_account(tx, accounting, &accounts, &account_code, &currency).await?;
    }
    Ok(())
}

async fn refresh_account(
    tx: &mut Transaction<'_, Postgres>,
    accounting: &AccountingRelations,
    accounts: &super::relations::AccountTrackingRelation,
    account_code: &str,
    currency: &str,
) -> Result<(), Status> {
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
    let current = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT id, debit, credit, locked, unlocked, total
           FROM {}
           WHERE account = $1 AND currency = $2
           FOR UPDATE"#,
        accounts.table()
    )))
    .bind(account_code)
    .bind(currency)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to lock tracked account: {error}")))?;
    let account_id: i64 = current
        .try_get("id")
        .map_err(|error| Status::internal(format!("Failed to read tracked account ID: {error}")))?;
    let desired = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT
               COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'debit'), 0) AS debit,
               COALESCE(SUM(line.amount) FILTER (WHERE line.side = 'credit'), 0) AS credit,
               COALESCE(SUM(
                   CASE WHEN line.side = 'debit' THEN line.amount ELSE -line.amount END
               ) FILTER (WHERE journal.locked_at IS NOT NULL), 0) AS locked,
               COALESCE(SUM(
                   CASE WHEN line.side = 'debit' THEN line.amount ELSE -line.amount END
               ) FILTER (WHERE journal.locked_at IS NULL), 0) AS unlocked,
               COALESCE(SUM(
                   CASE WHEN line.side = 'debit' THEN line.amount ELSE -line.amount END
               ), 0) AS total
           FROM {} line
           JOIN {} journal ON journal.id = line.journal_entry_id
           WHERE line.account_code = $1
             AND journal.currency = $2
             AND line.deleted = FALSE"#,
        accounting.journal_lines(),
        accounting.general_ledger()
    )))
    .bind(account_code)
    .bind(currency)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to calculate account balances: {error}")))?;

    let mut balances = [Decimal::ZERO; TRACKED_COLUMNS.len()];
    for (index, column) in TRACKED_COLUMNS.iter().enumerate() {
        let current_balance: Decimal = current.try_get(*column).map_err(|error| {
            Status::internal(format!("Failed to read account {column}: {error}"))
        })?;
        let desired_balance: Decimal = desired.try_get(*column).map_err(|error| {
            Status::internal(format!("Failed to read calculated account {column}: {error}"))
        })?;
        let difference = desired_balance - current_balance;
        balances[index] = if difference.is_zero() {
            current_balance
        } else {
            let change = if difference.is_sign_positive() {
                QuantityChange::Add(difference)
            } else {
                QuantityChange::Subtract(-difference)
            };
            post_quantity_entry_in_transaction(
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
            .balance
        };
    }

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"UPDATE {}
           SET debit = $2, credit = $3, locked = $4, unlocked = $5, total = $6
           WHERE id = $1"#,
        accounts.table()
    )))
    .bind(account_id)
    .bind(balances[0])
    .bind(balances[1])
    .bind(balances[2])
    .bind(balances[3])
    .bind(balances[4])
    .execute(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to update tracked account: {error}")))?;
    Ok(())
}
