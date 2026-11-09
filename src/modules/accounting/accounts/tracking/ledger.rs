use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::column_types::stored_money::{read_money_in_currency, read_optional_money_pair};
use crate::modules::accounting::AccountSide;
use crate::modules::accounting::relations::{
    AccountingRelations, accounting_currency, journal_lines_definition_id,
};
use crate::ledgers::numeric::{
    LedgerSource, MoneyChange, MoneyEntry, ledger::post_money_entry_in_transaction,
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
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"SELECT line.*, journal.currency AS journal_currency
               FROM {} line
               JOIN {} journal ON journal.id = line.journal_book_id
               WHERE line.id = $1"#,
            relations.journal_lines(),
            relations.journal_books()
        )))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let account: i64 = row.try_get("account_ref").map_err(crate::error::internal)?;
        let side: AccountSide = row
            .try_get::<String, _>("side")
            .map_err(crate::error::internal)?
            .parse()
            .map_err(crate::error::internal)?;
        let root: Option<i64> = row
            .try_get("corrects_line_id")
            .map_err(crate::error::internal)?;
        let root = root.or_else(|| matches!(mutation, LineMutation::Remove).then_some(*id));
        let amount = read_money_in_currency(&row, "amount", "journal_currency", &currency)?;
        let mut streams = vec![(format!("accounts:{account}"), amount)];
        if let Some(original) =
            read_optional_money_pair(&row, "original_amount", "original_currency")?
        {
            streams.push((
                format!("accounts:{account}:{}", original.currency().iso_alpha_code),
                original,
            ));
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
            post_money_entry_in_transaction(
                tx,
                MoneyEntry {
                    source: Some(LedgerSource {
                        table_definition_id: definition_id,
                        row_id: *id,
                        row_revision: row
                            .try_get("row_revision")
                            .map_err(crate::error::internal)?,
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
