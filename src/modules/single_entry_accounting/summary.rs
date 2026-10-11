//! State of the books for a period (§ 8(4)(b) of the decree): the opening
//! state, increases, decreases and closing state of every book item. Nothing
//! is stored; the closing state is the next period's opening state.

use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{books, model, obligations, statements, storage};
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
    fn add_quantity(&mut self, change: Decimal, opening: bool) -> Result<(), Status> {
        if opening {
            self.opening = model::add_quantity(self.opening, change)?;
        } else if change > Decimal::ZERO {
            self.increases = model::add_quantity(self.increases, change)?;
        } else {
            self.decreases = model::add_quantity(self.decreases, -change)?;
        }
        Ok(())
    }

    fn closing_quantity(self) -> Result<Decimal, Status> {
        model::add_quantity(model::add_quantity(self.opening, self.increases)?, -self.decreases)
    }

    fn add_money(&mut self, change: Decimal, opening: bool, currency: &str) -> Result<(), Status> {
        let change = model::money(change, currency)?;
        let (total, change) = if opening {
            (&mut self.opening, change)
        } else if change.is_positive() {
            (&mut self.increases, change)
        } else {
            (&mut self.decreases, change.negated())
        };
        *total = *model::money(*total, currency)?.add(change).map_err(Status::out_of_range)?.amount();
        Ok(())
    }

    fn closing_money(self, currency: &str) -> Result<Decimal, Status> {
        let opening = model::money(self.opening, currency)?;
        let increases = model::money(self.increases, currency)?;
        let decreases = model::money(self.decreases, currency)?;
        Ok(*opening.add(increases).and_then(|value| value.sub(decreases)).map_err(Status::out_of_range)?.amount())
    }

    fn is_empty(self) -> bool {
        self.opening.is_zero() && self.increases.is_zero() && self.decreases.is_zero()
    }
}

#[derive(Default)]
struct Item {
    currency: String,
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
        closing: text(item.amount.closing_money(&base.currency)?),
        opening_eur: text(item.eur.opening),
        increases_eur: text(item.eur.increases),
        decreases_eur: text(item.eur.decreases),
        closing_eur: text(item.eur.closing_money("EUR")?),
        opening_quantity: if quantities { text(item.quantity.opening) } else { String::new() },
        closing_quantity: if quantities { text(item.quantity.closing_quantity()?) } else { String::new() },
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

    let rows: Vec<(i64, String, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT entry.cash_account_id, account.currency, entry.amount, entry.amount_eur,
                entry.booked_on < $2 OR entry.kind = 'opening_balance' OR original.kind IS NOT DISTINCT FROM 'opening_balance'
         FROM single_entry_journal entry
         JOIN single_entry_cash_accounts account ON account.schema_id = entry.schema_id AND account.id = entry.cash_account_id
         LEFT JOIN single_entry_journal original ON original.schema_id = entry.schema_id AND original.id = entry.reverses_entry_id
         WHERE entry.schema_id = $1 AND entry.cash_account_id IS NOT NULL AND entry.booked_on <= $3",
    ).bind(schema).bind(period.starts_on.to_sqlx()).bind(period.ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut items: BTreeMap<i64, Item> = BTreeMap::new();
    for (id, currency, amount, amount_eur, opening) in rows {
        let item = items.entry(id).or_default();
        item.currency = currency;
        item.amount.add_money(amount.0, opening, &item.currency)?;
        item.eur.add_money(amount_eur.0, opening, "EUR")?;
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
        lines.push(line(base, items.get(&id).unwrap_or(&Item::default()), false)?);
    }

    let rows: Vec<(String, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT entry.transfer_reference,
                CASE WHEN entry.kind IN ('opening_transfer', 'transfer_adjustment') OR original.kind IN ('opening_transfer', 'transfer_adjustment') THEN entry.amount_eur ELSE -entry.amount_eur END,
                entry.booked_on < $2 OR entry.kind = 'opening_transfer' OR original.kind IS NOT DISTINCT FROM 'opening_transfer'
         FROM single_entry_journal entry
         LEFT JOIN single_entry_journal original ON original.schema_id = entry.schema_id AND original.id = entry.reverses_entry_id
         WHERE entry.schema_id = $1 AND entry.booked_on <= $3
           AND (entry.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment') OR original.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment'))",
    ).bind(schema).bind(period.starts_on.to_sqlx()).bind(period.ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut transit: BTreeMap<String, Item> = BTreeMap::new();
    for (reference, amount, opening) in rows {
        let item = transit.entry(reference).or_default();
        item.amount.add_money(amount.0, opening, "EUR")?;
        item.eur.add_money(amount.0, opening, "EUR")?;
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

    lines.extend(obligation_lines(connection, schema, period.starts_on, period.ends_on, period.id).await?);

    let rows: Vec<(i64, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT item_id, quantity_change, value_change_eur, effective_on < $2 OR kind = 'opening_balance'
         FROM single_entry_register_movements WHERE schema_id = $1 AND effective_on <= $3",
    ).bind(schema).bind(period.starts_on.to_sqlx()).bind(period.ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut items: BTreeMap<i64, Item> = BTreeMap::new();
    for (id, quantity, value, opening) in rows {
        let item = items.entry(id).or_default();
        item.quantity.add_quantity(quantity.0, opening)?;
        item.amount.add_money(value.0, opening, "EUR")?;
        item.eur.add_money(value.0, opening, "EUR")?;
    }
    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_items WHERE schema_id = $1 ORDER BY kind, reference, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let Some(item) = items.get(&id).filter(|item| !item.eur.is_empty() || !item.quantity.is_empty()) else {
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

/// Receivables and payables: the issued amount and positive valuations
/// increase an item; settlements and negative valuations decrease it.
async fn obligation_lines(
    connection: &mut PgConnection,
    schema: i64,
    starts_on: Date,
    ends_on: Date,
    period_id: i64,
) -> Result<Vec<api::BookLine>, Status> {
    let rows: Vec<(i64, String, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT obligation.id, obligation.currency, obligation.amount, obligation.amount_eur,
                COALESCE(opening.starts_on, obligation.issued_on) < $2 OR obligation.opening_period_id IS NOT DISTINCT FROM $4
         FROM single_entry_obligations obligation
         LEFT JOIN single_entry_periods opening ON opening.schema_id = obligation.schema_id AND opening.id = obligation.opening_period_id
         WHERE obligation.schema_id = $1 AND COALESCE(opening.starts_on, obligation.issued_on) <= $3
         ORDER BY obligation.issued_on, obligation.id",
    ).bind(schema).bind(starts_on.to_sqlx()).bind(ends_on.to_sqlx()).bind(period_id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut order = Vec::with_capacity(rows.len());
    let mut items: BTreeMap<i64, Item> = BTreeMap::new();
    for (id, currency, amount, amount_eur, opening) in rows {
        order.push(id);
        let item = items.entry(id).or_default();
        item.currency = currency;
        item.amount.add_money(amount.0, opening, &item.currency)?;
        item.eur.add_money(amount_eur.0, opening, "EUR")?;
    }
    let settlements: Vec<(i64, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT obligation_id, obligation_amount, obligation_amount_eur, booked_on < $2
         FROM single_entry_journal WHERE schema_id = $1 AND obligation_id IS NOT NULL AND booked_on <= $3",
    ).bind(schema).bind(starts_on.to_sqlx()).bind(ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for (id, amount, amount_eur, opening) in settlements {
        if let Some(item) = items.get_mut(&id) {
            item.amount.add_money(*model::money(amount.0, &item.currency)?.negated().amount(), opening, &item.currency)?;
            item.eur.add_money(*model::money(amount_eur.0, "EUR")?.negated().amount(), opening, "EUR")?;
        }
    }
    let valuations: Vec<(i64, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT obligation_id, value_change_eur, effective_on < $2
         FROM single_entry_obligation_valuations WHERE schema_id = $1 AND effective_on <= $3",
    ).bind(schema).bind(starts_on.to_sqlx()).bind(ends_on.to_sqlx()).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for (id, change, opening) in valuations {
        if let Some(item) = items.get_mut(&id) {
            item.eur.add_money(change.0, opening, "EUR")?;
        }
    }
    let mut lines = Vec::new();
    for id in order {
        let item = &items[&id];
        // Items settled before the period carry nothing into it.
        if item.amount.is_empty() && item.eur.is_empty() {
            continue;
        }
        let obligation = storage::obligation(connection, schema, id, Some(ends_on)).await?;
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
            statement_item: obligations::statement_item(kind, class, obligation.statement_item)? as i32,
            ..Default::default()
        };
        lines.push(line(base, item, false)?);
    }
    Ok(lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn opening_entries_are_part_of_the_opening_state() {
        let mut flow = Flow::default();
        flow.add_money(dec!(1000), true, "EUR").unwrap();
        flow.add_money(dec!(250), false, "EUR").unwrap();
        flow.add_money(dec!(-400), false, "EUR").unwrap();
        assert_eq!(flow, Flow { opening: dec!(1000), increases: dec!(250), decreases: dec!(400) });
        assert_eq!(flow.closing_money("EUR").unwrap(), dec!(850));
    }

    #[test]
    fn a_reversal_shows_as_the_opposite_movement() {
        let mut flow = Flow::default();
        flow.add_money(dec!(120), false, "EUR").unwrap();
        flow.add_money(dec!(-120), false, "EUR").unwrap();
        assert_eq!(flow.closing_money("EUR").unwrap(), Decimal::ZERO);
        assert!(!flow.is_empty());
    }
}
