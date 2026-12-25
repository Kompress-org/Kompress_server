use std::collections::HashMap;

use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::{money_from_decimal, require_iso_currency_code};
use crate::column_types::stored_decimal::StoredDecimal;
use crate::modules::accounting::AccountSide;
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, journal_lines_definition_id,
};
use crate::ledgers::numeric::{
    LedgerSource, MoneyChange, MoneyEntry, ledger::post_money_entry_with_relation,
    resolve_quantity_ledger_relation_in_transaction,
};

#[derive(Clone, Copy)]
enum LineMutation {
    Add,
    Remove,
}

pub(crate) async fn record_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
) -> Result<(), Status> {
    record_lines(tx, relations, line_ids, LineMutation::Add, None, None).await
}

pub(crate) async fn record_journal_lines_with_context(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
    currency: Option<&str>,
    definition_id: Option<i64>,
) -> Result<(), Status> {
    record_lines(tx, relations, line_ids, LineMutation::Add, currency, definition_id).await
}

pub(crate) async fn record_removed_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
) -> Result<(), Status> {
    record_lines(tx, relations, line_ids, LineMutation::Remove, None, None).await
}

pub(crate) async fn record_removed_journal_lines_with_context(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
    currency: Option<&str>,
    definition_id: Option<i64>,
) -> Result<(), Status> {
    record_lines(tx, relations, line_ids, LineMutation::Remove, currency, definition_id).await
}

async fn record_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
    mutation: LineMutation,
    currency: Option<&str>,
    definition_id: Option<i64>,
) -> Result<(), Status> {
    if line_ids.is_empty() {
        return Ok(());
    }
    let owned_currency = match currency {
        Some(currency) => currency.to_owned(),
        None => accounting_currency(tx, relations).await?,
    };
    let expected = require_iso_currency_code(&owned_currency).map_err(crate::error::internal)?;
    let definition_id = match definition_id {
        Some(id) => id,
        None => journal_lines_definition_id(tx, relations).await?,
    };
    let ledger =
        resolve_quantity_ledger_relation_in_transaction(tx, relations.profile_name()).await?;
    let rows = sqlx::query_as::<
        _,
        (
            i64,
            i64,
            String,
            Option<i64>,
            i64,
            StoredDecimal,
            String,
            Option<StoredDecimal>,
            Option<String>,
        ),
    >(
        "SELECT line.id, line.account_ref, line.side, line.corrects_line_id, line.row_revision,
                line.amount, journal.currency, line.original_amount, line.original_currency
         FROM journal_lines line
         JOIN journal_books journal
           ON journal.id = line.journal_book_id AND journal.schema_id = line.schema_id
         WHERE line.id = ANY($1) AND line.schema_id = $2",
    )
    .bind(line_ids)
    .bind(relations.schema_id())
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut rows_by_id = HashMap::with_capacity(rows.len());
    for row in rows {
        rows_by_id.insert(row.0, row);
    }
    for id in line_ids {
        let (
            _,
            account,
            side_raw,
            corrects_line_id,
            row_revision,
            raw_amount,
            journal_currency,
            raw_original_amount,
            original_currency,
        ) = rows_by_id
            .get(id)
            .ok_or_else(|| crate::error::internal(format!("Journal line {id} was not found")))?;
        let account = *account;
        let side: AccountSide = side_raw.parse().map_err(crate::error::internal)?;
        let root = corrects_line_id
            .or_else(|| matches!(mutation, LineMutation::Remove).then_some(*id));
        let amount =
            money_from_decimal(raw_amount.0, journal_currency).map_err(crate::error::internal)?;
        if amount.currency() != expected {
            return Err(crate::error::data_loss(format!(
                "Stored money uses {}, but expected {}",
                amount.currency().iso_alpha_code,
                expected.iso_alpha_code
            )));
        }
        let mut streams = vec![(format!("accounts:{account}"), amount)];
        match (raw_original_amount, original_currency.as_deref()) {
            (Some(amount), Some(currency)) => {
                let original =
                    money_from_decimal(amount.0, currency).map_err(crate::error::internal)?;
                streams.push((
                    format!("accounts:{account}:{}", original.currency().iso_alpha_code),
                    original,
                ));
            }
            (None, None) => {}
            _ => {
                return Err(crate::error::data_loss(
                    "Stored money has an incomplete amount/currency pair",
                ));
            }
        }
        for (name, amount) in streams {
            if amount.is_zero() {
                continue;
            }
            let signed = if matches!(side, AccountSide::Debit) {
                amount
            } else {
                -amount
            };
            let corrects_entry_id = if let Some(root) = root {
                Some(
                    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                        r#"SELECT id FROM {}
                       WHERE source_table_definition_id = $1 AND source_row_id = $2
                         AND name = $3 AND corrects_entry_id IS NULL"#,
                        ledger.table()
                    )))
                    .bind(definition_id)
                    .bind(root)
                    .bind(&name)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(crate::error::internal)?,
                )
            } else {
                None
            };
            post_money_entry_with_relation(
                tx,
                &ledger,
                MoneyEntry {
                    source: Some(LedgerSource {
                        table_definition_id: definition_id,
                        row_id: *id,
                        row_revision: *row_revision,
                        script_id: None,
                        effect_index: None,
                    }),
                    corrects_entry_id,
                    profile_name: relations.profile_name().to_owned(),
                    name,
                    change: MoneyChange::from_signed(if matches!(mutation, LineMutation::Remove) {
                        -signed
                    } else {
                        signed
                    }),
                },
                true,
            )
            .await?;
        }
    }
    Ok(())
}
