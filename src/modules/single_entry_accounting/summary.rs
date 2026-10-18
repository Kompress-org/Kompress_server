use crate::column_types::money as amounts;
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
use crate::column_types::money::{IsoMoney, format_decimal, money_from_decimal};
use crate::column_types::stored_decimal::StoredDecimal;

/// One measure of a book item over a period. Opening balances recorded in the
/// period belong to the opening state, not to its increases.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Flow<T> {
    opening: T,
    increases: T,
    decreases: T,
}

impl Flow<IsoMoney> {
    fn new(currency: &str) -> Result<Self, Status> {
        let zero = amounts::zero(currency)?;
        Ok(Self {
            opening: zero,
            increases: zero,
            decreases: zero,
        })
    }

    fn add_entry(&mut self, change: IsoMoney, opening: bool) -> Result<(), Status> {
        let (total, change) = if opening {
            (&mut self.opening, change)
        } else if change.is_positive() {
            (&mut self.increases, change)
        } else {
            (&mut self.decreases, -change)
        };
        *total = amounts::add(*total, change)?;
        Ok(())
    }

    fn closing_money(self) -> Result<IsoMoney, Status> {
        amounts::subtract(amounts::add(self.opening, self.increases)?, self.decreases)
    }

    fn is_empty(self) -> bool {
        self.opening.is_zero() && self.increases.is_zero() && self.decreases.is_zero()
    }
}

impl Flow<Decimal> {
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
        model::add_quantity(
            model::add_quantity(self.opening, self.increases)?,
            -self.decreases,
        )
    }

    fn is_empty(self) -> bool {
        self.opening.is_zero() && self.increases.is_zero() && self.decreases.is_zero()
    }
}

struct Item {
    amount: Flow<IsoMoney>,
    accounting: Flow<IsoMoney>,
    quantity: Flow<Decimal>,
}

impl Item {
    fn new(currency: &str, accounting: &str) -> Result<Self, Status> {
        Ok(Self {
            amount: Flow::new(currency)?,
            accounting: Flow::new(accounting)?,
            quantity: Flow::default(),
        })
    }
}

fn line(
    base: api::BookLine,
    item: &Item,
    quantities: bool,
) -> Result<api::BookLine, Status> {
    Ok(api::BookLine {
        opening: format_decimal(item.amount.opening.amount()),
        increases: format_decimal(item.amount.increases.amount()),
        decreases: format_decimal(item.amount.decreases.amount()),
        closing: format_decimal(item.amount.closing_money()?.amount()),
        opening_accounting: format_decimal(item.accounting.opening.amount()),
        increases_accounting: format_decimal(item.accounting.increases.amount()),
        decreases_accounting: format_decimal(item.accounting.decreases.amount()),
        closing_accounting: format_decimal(item.accounting.closing_money()?.amount()),
        opening_quantity: if quantities {
            format_decimal(&item.quantity.opening)
        } else {
            String::new()
        },
        closing_quantity: if quantities {
            format_decimal(&item.quantity.closing_quantity()?)
        } else {
            String::new()
        },
        ..base
    })
}

pub(super) async fn summary(
    connection: &mut PgConnection,
    schema: i64,
    period_id: i64,
) -> Result<api::BookSummary, Status> {
    let period = storage::period(connection, schema, period_id).await?;
    let accounting = storage::accounting_currency(connection, schema).await?;
    let mut lines = Vec::new();

    // Opening balances, and reversals of them in the same period, belong to
    // the opening state; a later period's reversal is a movement of that period.
    let rows: Vec<(Option<i64>, Option<String>, Option<i64>, Option<i64>, String, StoredDecimal, StoredDecimal, StoredDecimal, bool)> = sqlx::query_as(
        "SELECT line.cash_account_id, line.transfer_reference, line.obligation_id, line.register_item_id,
                COALESCE(account.currency, obligation.currency, $4), line.amount, line.amount_accounting, COALESCE(line.quantity, 0),
                posting.booked_on < $2 OR posting.kind = 'opening'
                    OR (original.kind IS NOT DISTINCT FROM 'opening' AND original.period_id = posting.period_id)
         FROM single_entry_posting_lines line
         JOIN single_entry_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
         LEFT JOIN single_entry_cash_accounts account ON account.schema_id = line.schema_id AND account.id = line.cash_account_id
         LEFT JOIN single_entry_obligations obligation ON obligation.schema_id = line.schema_id AND obligation.id = line.obligation_id
         LEFT JOIN single_entry_postings original ON original.schema_id = posting.schema_id AND original.id = posting.reverses_posting_id
         WHERE line.schema_id = $1 AND line.category_id IS NULL AND posting.booked_on <= $3",
    ).bind(schema).bind(period.starts_on.to_sqlx()).bind(period.ends_on.to_sqlx()).bind(&accounting).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut cash: BTreeMap<i64, Item> = BTreeMap::new();
    let mut transit: BTreeMap<String, Item> = BTreeMap::new();
    let mut obligations: BTreeMap<i64, Item> = BTreeMap::new();
    let mut registers: BTreeMap<i64, Item> = BTreeMap::new();
    for (
        account,
        reference,
        obligation,
        register,
        currency,
        amount,
        amount_accounting,
        quantity,
        opening,
    ) in rows
    {
        let new = || Item::new(&currency, &accounting);
        let item = match (account, reference, obligation, register) {
            (Some(id), _, _, _) => cash.entry(id).or_insert(new()?),
            (_, Some(reference), _, _) => transit.entry(reference).or_insert(new()?),
            (_, _, Some(id), _) => obligations.entry(id).or_insert(new()?),
            (_, _, _, Some(id)) => registers.entry(id).or_insert(new()?),
            _ => {
                return Err(Status::data_loss(
                    "A single-entry posting line has no book item",
                ));
            }
        };
        let money = |amount: Decimal, currency: &str| {
            money_from_decimal(amount, currency).map_err(crate::error::internal)
        };
        item.amount.add_entry(money(amount.0, &currency)?, opening)?;
        item.accounting
            .add_entry(money(amount_accounting.0, &accounting)?, opening)?;
        item.quantity.add_quantity(quantity.0, opening)?;
    }

    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_cash_accounts WHERE schema_id = $1 ORDER BY name, id",
    )
    .bind(schema)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for id in ids {
        let account = storage::cash_account(connection, schema, id, Some(period.ends_on)).await?;
        let base = api::BookLine {
            book: api::BookKind::CashAccount as i32,
            item_id: account.id,
            label: account.name,
            currency: account.currency,
            line_id: account.line_id,
            ..Default::default()
        };
        let empty = Item::new(&base.currency, &accounting)?;
        lines.push(line(base, cash.get(&id).unwrap_or(&empty), false)?);
    }

    let transit_line = books::settings(connection, schema).await?.transit_line_id;
    for (reference, item) in transit
        .into_iter()
        .filter(|(_, item)| !item.accounting.is_empty())
    {
        let base = api::BookLine {
            book: api::BookKind::Transit as i32,
            item_id: reference.clone(),
            label: reference,
            currency: accounting.clone(),
            line_id: transit_line.clone(),
            ..Default::default()
        };
        lines.push(line(base, &item, false)?);
    }

    // Items settled before the period carry nothing into it.
    let classes = storage::book_classes(connection, schema).await?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM single_entry_obligations WHERE schema_id = $1 ORDER BY issued_on, id",
    )
    .bind(schema)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    for id in ids {
        let Some(item) = obligations
            .get(&id)
            .filter(|item| !item.amount.is_empty() || !item.accounting.is_empty())
        else {
            continue;
        };
        let obligation = storage::obligation(connection, schema, id, Some(period.ends_on)).await?;
        let kind: api::ObligationKind = model::choice(obligation.kind, "obligation kind")?;
        let class = statements::item_class(&classes, &obligation.class_id)?;
        let line_id = super::obligations::line_id(&obligation, class).to_string();
        let base = api::BookLine {
            book: if kind == api::ObligationKind::Receivable {
                api::BookKind::Receivable as i32
            } else {
                api::BookKind::Payable as i32
            },
            item_id: obligation.id,
            label: obligation.document_number,
            currency: obligation.currency,
            counterparty: obligation.counterparty,
            line_id,
            class_id: obligation.class_id,
            ..Default::default()
        };
        lines.push(line(base, item, false)?);
    }

    let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM single_entry_register_items WHERE schema_id = $1 ORDER BY class_id, reference, id")
        .bind(schema).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in ids {
        let Some(item) = registers
            .get(&id)
            .filter(|item| !item.accounting.is_empty() || !item.quantity.is_empty())
        else {
            continue;
        };
        let register = storage::register_item(connection, schema, id, Some(period.ends_on)).await?;
        let class = statements::item_class(&classes, &register.class_id)?;
        let base = api::BookLine {
            book: api::BookKind::Register as i32,
            item_id: register.id,
            label: format!("{} {}", register.reference, register.name)
                .trim()
                .to_string(),
            currency: accounting.clone(),
            quantity_unit: register.quantity_unit,
            line_id: class.line_id.clone(),
            class_id: register.class_id,
            ..Default::default()
        };
        lines.push(line(base, item, true)?);
    }

    let period = storage::periods(connection, schema)
        .await?
        .into_iter()
        .find(|value| value.id == period_id.to_string())
        .ok_or_else(|| Status::not_found("Period not found"))?;
    Ok(api::BookSummary {
        period: Some(period),
        lines,
        accounting_currency: accounting,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn of(amount: Decimal, currency: &str) -> IsoMoney {
        money_from_decimal(amount, currency).unwrap()
    }

    #[test]
    fn opening_entries_are_part_of_the_opening_state() {
        let eur = |amount| of(amount, "EUR");
        let mut flow = Flow::new("EUR").unwrap();
        flow.add_entry(eur(dec!(1000)), true).unwrap();
        flow.add_entry(eur(dec!(250)), false).unwrap();
        flow.add_entry(eur(dec!(-400)), false).unwrap();
        assert_eq!(
            flow,
            Flow {
                opening: eur(dec!(1000)),
                increases: eur(dec!(250)),
                decreases: eur(dec!(400))
            }
        );
        assert_eq!(flow.closing_money().unwrap(), eur(dec!(850)));
    }

    #[test]
    fn native_money_flows_and_fractional_quantities_keep_their_units() {
        let mut foreign = Flow::new("JPY").unwrap();
        foreign.add_entry(of(dec!(100), "JPY"), true).unwrap();
        foreign.add_entry(of(dec!(-25), "JPY"), false).unwrap();
        assert_eq!(foreign.closing_money().unwrap(), of(dec!(75), "JPY"));
        assert!(foreign.add_entry(of(dec!(1), "EUR"), false).is_err());
        let mut quantity = Flow::default();
        quantity.add_quantity(dec!(0.125), true).unwrap();
        quantity.add_quantity(dec!(-0.025), false).unwrap();
        assert_eq!(quantity.closing_quantity().unwrap(), dec!(0.1));
    }

    #[test]
    fn a_reversal_shows_as_the_opposite_movement() {
        let mut flow = Flow::new("EUR").unwrap();
        flow.add_entry(of(dec!(120), "EUR"), false).unwrap();
        flow.add_entry(of(dec!(-120), "EUR"), false).unwrap();
        assert!(flow.closing_money().unwrap().is_zero());
        assert!(!flow.is_empty());
    }
}
