use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::{money_from_decimal, require_iso_currency_code};
use crate::column_types::stored_decimal::StoredDecimal;
use crate::modules::accounting::AccountSide;
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, journal_lines_definition_id,
};
use crate::ledgers::numeric::{
    LedgerSource, MoneyChange, MoneyEntry, ledger::post_column_money_entry,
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
    record_lines(tx, relations, line_ids, LineMutation::Add).await
}

pub(crate) async fn record_removed_journal_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
) -> Result<(), Status> {
    record_lines(tx, relations, line_ids, LineMutation::Remove).await
}

async fn record_lines(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    line_ids: &[i64],
    mutation: LineMutation,
) -> Result<(), Status> {
    if line_ids.is_empty() {
        return Ok(());
    }
    let currency = accounting_currency(tx, relations).await?;
    let definition_id = journal_lines_definition_id(tx, relations).await?;
    let ledger =
        resolve_quantity_ledger_relation_in_transaction(tx, relations.profile_name()).await?;
    for id in line_ids {
        let row = sqlx::query!(
            r#"SELECT line.account_ref, line.side, line.corrects_line_id, line.row_revision,
                      line.amount AS "amount: StoredDecimal", journal.currency,
                      line.original_amount AS "original_amount: StoredDecimal", line.original_currency
               FROM journal_lines line
               JOIN journal_books journal ON journal.id = line.journal_book_id AND journal.schema_id = line.schema_id
               WHERE line.id = $1 AND line.schema_id = $2"#,
            *id,
            relations.schema_id(),
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let account = row.account_ref;
        let side: AccountSide = row.side.parse().map_err(crate::error::internal)?;
        let root = row.corrects_line_id
            .or_else(|| matches!(mutation, LineMutation::Remove).then_some(*id));
        let amount = money_from_decimal(row.amount.0, &row.currency).map_err(crate::error::internal)?;
        let expected = require_iso_currency_code(&currency).map_err(crate::error::internal)?;
        if amount.currency() != expected {
            return Err(crate::error::data_loss(format!(
                "Stored money uses {}, but expected {}",
                amount.currency().iso_alpha_code,
                expected.iso_alpha_code
            )));
        }
        let mut streams = vec![(format!("accounts:{account}"), amount)];
        match (row.original_amount, row.original_currency.as_deref()) {
            (Some(amount), Some(currency)) => {
                let original = money_from_decimal(amount.0, currency).map_err(crate::error::internal)?;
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
                // A line of zero writes no entry, so the first entry may belong to a later correction.
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    r#"SELECT id FROM {}
                       WHERE source_table_definition_id = $1 AND name = $3 AND corrects_entry_id IS NULL
                         AND source_row_id IN (
                             SELECT $2 UNION ALL
                             SELECT line.id FROM journal_lines root
                             JOIN journal_lines line ON line.schema_id = root.schema_id AND line.corrects_line_id = root.id
                              AND line.source_table_definition_id = root.source_table_definition_id AND line.source_record_id = root.source_record_id
                             WHERE root.id = $2 AND root.schema_id = $4)
                       ORDER BY id LIMIT 1"#,
                    ledger.table()
                )))
                .bind(definition_id)
                .bind(root)
                .bind(&name)
                .bind(relations.schema_id())
                .fetch_optional(&mut **tx)
                .await
                .map_err(crate::error::internal)?
            } else {
                None
            };
            post_column_money_entry(
                tx,
                MoneyEntry {
                    source: Some(LedgerSource {
                        table_definition_id: definition_id,
                        row_id: *id,
                        row_revision: row.row_revision,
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
            )
            .await?;
        }
    }
    Ok(())
}
