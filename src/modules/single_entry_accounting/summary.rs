//! State of the books for a period (§ 8(4)(b) of the decree): the opening
//! state, increases, decreases and closing state of every book item. Nothing
//! is stored; the closing state is the next period's opening state.

use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{books, model, statements, storage};
use crate::column_types::stored_decimal::StoredDecimal;

/// One measure of a book item over a period. Opening balances recorded in the
/// period belong to the opening state, not to its increases.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Flow {
    opening: Decimal,
    increases: Decimal,
    decreases: Decimal,
}

impl Flow {
    fn add(&mut self, change: Decimal, opening: bool) -> Result<(), Status> {
        if opening {
            self.opening = model::add(self.opening, change)?;
        } else if change > Decimal::ZERO {
            self.increases = model::add(self.increases, change)?;
        } else {
            self.decreases = model::add(self.decreases, -change)?;
        }
        Ok(())
    }

    fn closing(self) -> Result<Decimal, Status> {
        model::add(model::add(self.opening, self.increases)?, -self.decreases)
    }

    fn is_empty(self) -> bool {
        self.opening.is_zero() && self.increases.is_zero() && self.decreases.is_zero()
    }
}

#[derive(Default)]
struct Item {
    amount: Flow,
    eur: Flow,
    quantity: Flow,
}

fn text(value: Decimal) -> String {
    value.normalize().to_string()
}

fn line(base: api::BookLine, item: &Item, quantities: bool) -> Result<api::BookLine, Status> {
    Ok(api::BookLine {
        opening: text(item.amount.opening),
        increases: text(item.amount.increases),
        decreases: text(item.amount.decreases),
        closing: text(item.amount.closing()?),
        opening_eur: text(item.eur.opening),
        increases_eur: text(item.eur.increases),
        decreases_eur: text(item.eur.decreases),
        closing_eur: text(item.eur.closing()?),
        opening_quantity: if quantities { text(item.quantity.opening) } else { String::new() },
        closing_quantity: if quantities { text(item.quantity.closing()?) } else { String::new() },
        ..base
    })
}

pub(super) async fn summary(
    connection: &mut PgConnection,
    schema: i64,
    period_id: i64,
) -> Result<api::BookSummary, Status> {
    let period = storage::period(connection, schema, period_id).await?;
    let mut lines = Vec::new();

    // Opening balances, and reversals of them in the same period, belong to
    // the opening state; a later period's reversal is a movement of that period.
    let rows: Vec<(Option<i64>, Option<String>, Option<i64>, Option<i64>, StoredDecimal, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT line.cash_account_id, line.transfer_reference, line.obligation_id, line.register_item_id,
                line.amount, line.amount_eur, COALESCE(line.quantity, 0),
                posting.booked_on < $2 OR posting.kind = 'opening'
                    OR (original.kind IS NOT DISTINCT FROM 'opening' AND original.period_id = posting.period_id)
         FROM single_entry_posting_lines line
         JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
         LEFT JOIN single_entry_postings original ON original.schema_id = posting.schema_id AND original.id = posting.reverses_posting_id
         WHERE line.schema_id = $1 AND line.category_id IS NULL AND posting.booked_on <= $3",
    ).bind(schema).bind(period.starts_on.to_sqlx()).bind(period.ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut cash: BTreeMap<i64, Item> = BTreeMap::new();
    let mut transit: BTreeMap<String, Item> = BTreeMap::new();
    let mut obligations: BTreeMap<i64, Item> = BTreeMap::new();
    let mut registers: BTreeMap<i64, Item> = BTreeMap::new();
    for (account, reference, obligation, register, amount, amount_eur, quantity, opening) in rows {
        let item = match (account, reference, obligation, register) {
            (Some(id), _, _, _) => cash.entry(id).or_default(),
            (_, Some(reference), _, _) => transit.entry(reference).or_default(),
            (_, _, Some(id), _) => obligations.entry(id).or_default(),
            (_, _, _, Some(id)) => registers.entry(id).or_default(),
            _ => return Err(Status::data_loss("A single-entry posting line has no book item")),
        };
        item.amount.add(amount.0, opening)?;
        item.eur.add(amount_eur.0, opening)?;
        item.quantity.add(quantity.0, opening)?;
    }

    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_cash_accounts WHERE schema_id = $1 ORDER BY name, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let account = storage::cash_account(connection, schema, id, Some(period.ends_on)).await?;
        let kind: api::CashAccountKind = model::choice(account.kind, "cash account kind")?;
        let statement_item = books::cash_statement_item(kind, account.statement_item)?;
        let base = api::BookLine {
            book: api::BookKind::CashAccount as i32,
            item_id: account.id,
            label: account.name,
            currency: account.currency,
            statement_item: statement_item as i32,
            ..Default::default()
        };
        lines.push(line(base, cash.get(&id).unwrap_or(&Item::default()), false)?);
    }

    for (reference, item) in transit.into_iter().filter(|(_, item)| !item.eur.is_empty()) {
        let base = api::BookLine {
            book: api::BookKind::Transit as i32,
            item_id: reference.clone(),
            label: reference,
            currency: "EUR".into(),
            statement_item: api::StatementItem::TransfersInTransit as i32,
            ..Default::default()
        };
        lines.push(line(base, &item, false)?);
    }

    // Items settled before the period carry nothing into it.
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_obligations WHERE schema_id = $1 ORDER BY issued_on, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let Some(item) = obligations.get(&id).filter(|item| !item.amount.is_empty() || !item.eur.is_empty()) else {
            continue;
        };
        let obligation = storage::obligation(connection, schema, id, Some(period.ends_on)).await?;
        let kind: api::ObligationKind = model::choice(obligation.kind, "obligation kind")?;
        let class: api::ObligationClass = model::choice(obligation.classification, "obligation classification")?;
        let base = api::BookLine {
            book: if kind == api::ObligationKind::Receivable {
                api::BookKind::Receivable as i32
            } else {
                api::BookKind::Payable as i32
            },
            item_id: obligation.id,
            label: obligation.document_number,
            currency: obligation.currency,
            obligation_class: class as i32,
            counterparty: obligation.counterparty,
            statement_item: super::obligations::statement_item(kind, class, obligation.statement_item)? as i32,
            ..Default::default()
        };
        lines.push(line(base, item, false)?);
    }

    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_items WHERE schema_id = $1 ORDER BY kind, reference, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let Some(item) = registers.get(&id).filter(|item| !item.eur.is_empty() || !item.quantity.is_empty()) else {
            continue;
        };
        let register = storage::register_item(connection, schema, id, Some(period.ends_on)).await?;
        let kind: api::RegisterKind = model::choice(register.kind, "register kind")?;
        let base = api::BookLine {
            book: api::BookKind::Register as i32,
            item_id: register.id,
            label: format!("{} {}", register.reference, register.name).trim().to_string(),
            currency: "EUR".into(),
            quantity_unit: register.quantity_unit,
            register_kind: kind as i32,
            statement_item: statements::register_statement_item(kind)? as i32,
            ..Default::default()
        };
        lines.push(line(base, item, true)?);
    }

    let period = storage::periods(connection, schema)
        .await?
        .into_iter()
        .find(|value| value.id == period_id.to_string())
        .ok_or_else(|| Status::not_found("Period not found"))?;
    Ok(api::BookSummary { period: Some(period), lines })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn opening_entries_are_part_of_the_opening_state() {
        let mut flow = Flow::default();
        flow.add(dec!(1000), true).unwrap();
        flow.add(dec!(250), false).unwrap();
        flow.add(dec!(-400), false).unwrap();
        assert_eq!(flow, Flow { opening: dec!(1000), increases: dec!(250), decreases: dec!(400) });
        assert_eq!(flow.closing().unwrap(), dec!(850));
    }

    #[test]
    fn a_reversal_shows_as_the_opposite_movement() {
        let mut flow = Flow::default();
        flow.add(dec!(120), false).unwrap();
        flow.add(dec!(-120), false).unwrap();
        assert_eq!(flow.closing().unwrap(), Decimal::ZERO);
        assert!(!flow.is_empty());
    }
}
