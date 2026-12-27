use super::super::setup;
use super::{
    api::{OpeningRequest, OpeningReview, OpeningState::*},
    data::{Filter, Record, Store},
    evaluate::Values,
    plan::Plan,
    *,
};
use crate::{
    auth::rbac::{self, action},
    catalog::shared::table_resolution::require_data_scope,
    error::database,
    modules::accounting::periods::PeriodStatus,
    tables_data::{grpc::UserTablePreferences, operations::row_batch::RowBatch},
};
use common::{
    decimal::format_decimal,
    iso_money::{IsoMoney, money_from_decimal, money_to_proto, round_money},
    money::MoneyRounding,
};
use prost::Message;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

pub(super) struct Opening {
    pub review: OpeningReview,
    schema: i64,
    definition: api::Connection,
    source: i64,
    changes: HashMap<i64, Change>,
}

struct Change {
    plan: Plan,
    quantity: Decimal,
    cost: IsoMoney,
}

#[derive(sqlx::FromRow)]
struct Prior {
    source_table: i64,
    source_row: i64,
    card_row: i64,
    receipt_table: i64,
    receipt_row: i64,
    opened_quantity: Decimal,
    opened_cost: Decimal,
    currency: String,
}

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-connect-review-stale")
}

fn problem(key: &'static str, number: &str) -> Status {
    crate::i18n::status_args(Code::FailedPrecondition, key, &[("number", number.into())])
}

fn text(cell: &Cell) -> Result<String> {
    match cell {
        Cell::Text(value) => Ok(value.clone()),
        Cell::Empty => Ok(String::new()),
        _ => Err(invalid()),
    }
}

fn quantity(cell: &Cell) -> Result<Decimal> {
    match cell {
        Cell::Decimal(value) => Ok(*value),
        Cell::Empty => Ok(Decimal::ZERO),
        _ => Err(invalid()),
    }
}

fn price(cell: &Cell) -> Option<IsoMoney> {
    match cell {
        Cell::Money(value) if !value.amount().is_sign_negative() => Some(*value),
        _ => None,
    }
}

impl Prior {
    fn correction(
        &self,
        o: &api::OpeningMapping,
        card: Option<&Record>,
        entry: Option<Record>,
        after: Decimal,
        cost: IsoMoney,
        values: &mut Values,
    ) -> Result<api::OpeningState> {
        let (Some(card), Some(entry)) = (card, entry) else {
            return Ok(OpeningBroken);
        };
        if entry.read(need(&o.receipt_card)?)?.link_id() != Some(self.card_row) {
            return Ok(OpeningBroken);
        }
        let received = quantity(&entry.read(need(&o.receipt_quantity)?)?)?;
        let balance = quantity(&card.read(need(&o.quantity)?)?)?;
        let delta = after.checked_sub(self.opened_quantity).ok_or_else(invalid)?;
        let corrected = received.checked_add(delta).ok_or_else(invalid)?;
        let remaining = balance.checked_add(delta).ok_or_else(invalid)?;
        if remaining < Decimal::ZERO || corrected < Decimal::ZERO {
            return Ok(OpeningNegative);
        }
        if remaining < quantity(&card.read(need(&o.reserved)?)?)? {
            return Ok(OpeningReserved);
        }
        if *cost.amount() != self.opened_cost {
            let current = price(&entry.read(need(&o.receipt_cost)?)?);
            if received != self.opened_quantity || current.is_none_or(|v| *v.amount() != self.opened_cost) {
                return Ok(OpeningAverageRequired);
            }
            values.insert(need(&o.receipt_cost)?.id, Cell::Money(cost));
        }
        if !delta.is_zero() {
            values.insert(need(&o.receipt_quantity)?.id, Cell::Decimal(corrected));
        }
        Ok(OpeningCorrect)
    }
}

async fn cards(
    store: &mut Store<'_>,
    table: i64,
    key: i64,
) -> Result<HashMap<i64, (String, Record)>> {
    let mut result = HashMap::new();
    let mut before = 0;
    loop {
        let page = store
            .rows(
                table,
                Filter {
                    page: Some((before, 500)),
                    include_retired: true,
                    ..Default::default()
                },
            )
            .await?;
        let Some(last) = page.last() else { break };
        before = last.id;
        for row in page {
            let number = text(row.cells.get(&key).ok_or_else(invalid)?)?;
            result.insert(row.id, (number, row));
        }
    }
    Ok(result)
}

impl Opening {
    pub async fn compute(store: &mut Store<'_>, request: &OpeningRequest) -> Result<Self> {
        let schema = require_data_scope(&mut *store.db, &request.profile).await?;
        let definition = setup::load(store.db, schema, &request.connection).await?;
        let o = need(&definition.opening)?;
        let card = need(&definition.source)?;
        let receipt = need(&o.receipt)?;
        store.relation(card.id).await?;
        let receipts = store.relation(receipt.id).await?;
        let (start, status, previous, profile): (jiff_sqlx::Date, PeriodStatus, Option<i64>, Option<String>) =
            sqlx::query_as(
                "SELECT p.period_start, p.status, prev.schema_id, s.name
                 FROM periods p
                 LEFT JOIN periods prev ON prev.id = p.previous_period_id AND prev.financial_year_id IS NULL
                 LEFT JOIN schemas s ON s.id = prev.schema_id
                 WHERE p.id = $1 AND p.schema_id = $2 AND p.financial_year_id IS NULL"
            ).bind(request.period).bind(schema).fetch_optional(&mut *store.db).await.map_err(database)?.ok_or_else(invalid)?;
        if status != PeriodStatus::Open {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-62811aa6901a",
            ));
        }
        let previous = previous.filter(|id| *id != schema).ok_or_else(|| {
            crate::i18n::status(Code::FailedPrecondition, "server-connect-opening-previous")
        })?;
        let start = start.to_jiff();
        let mut review = OpeningReview {
            previous_profile: profile.ok_or_else(invalid)?,
            date: start.to_string(),
            label: format!("{}{}", o.year_prefix, start.year()),
            ..Default::default()
        };
        let currency = receipts
            .column(need(&o.receipt_cost)?.id)?
            .currency
            .as_deref()
            .ok_or_else(invalid)?;
        let (source, columns) =
            setup::previous_columns(store.db, previous, store.role, &definition).await?;
        let key = need(&o.number)?.id;
        let mut old = cards(store, source, columns[&key]).await?;
        let current = cards(store, card.id, key).await?;
        let mut occupied: HashSet<_> = current.values().map(|(n, _)| n.clone()).collect();
        let saved: Vec<Prior> = sqlx::query_as(
            "SELECT source_table, source_row, card_row, receipt_table, receipt_row,
                    opened_quantity, opened_cost, currency
             FROM table_connection_openings WHERE period_id = $1 AND card_table = $2",
        )
        .bind(request.period)
        .bind(card.id)
        .fetch_all(&mut *store.db)
        .await
        .map_err(database)?;
        review.corrections = !saved.is_empty();
        let ids = saved.iter().map(|p| p.receipt_row).collect::<Vec<_>>();
        store.prefetch_ids(receipt.id, &ids, true).await?;
        let mut lines = BTreeMap::new();
        for prior in saved {
            if prior.source_table != source || prior.receipt_table != receipt.id || prior.currency != currency {
                return Err(missing());
            }
            let (number, row) = match old.remove(&prior.source_row) {
                Some((number, row)) => (number, Some(row)),
                None => (current.get(&prior.card_row).map(|(n, _)| n.clone()).unwrap_or_default(), None),
            };
            lines.insert((number, prior.source_row), (row, Some(prior)));
        }
        for (id, (number, row)) in old {
            lines.insert((number, id), (Some(row), None));
        }

        let mut changes = HashMap::new();
        let mut hash = Sha256::new();
        hash.update(request.encode_length_delimited_to_vec());
        hash.update(source.to_be_bytes());
        let mut total = money_from_decimal(Decimal::ZERO, currency)
            .map_err(crate::error::internal)?;
        for ((number, source_row), (row, prior)) in lines {
            let target = prior.as_ref().and_then(|p| current.get(&p.card_row)).map(|(_, r)| r);
            let read = |field: &Option<api::Column>| -> Result<Cell> {
                let c = need(field)?;
                match &row {
                    Some(r) => r.cells.get(&columns[&c.id]).cloned().ok_or_else(invalid),
                    None => target.map_or(Ok(Cell::Empty), |r| r.read(c)),
                }
            };
            let after = if row.is_some() {
                quantity(&read(&o.quantity)?)?
            } else {
                Decimal::ZERO
            };
            let missing_number = row.is_some() && number.trim().is_empty();
            if after.is_zero() && (prior.is_none() || missing_number) {
                if !review.corrections {
                    review.left_out += 1;
                }
                continue;
            }
            let before = prior.as_ref().map_or(Decimal::ZERO, |p| p.opened_quantity);
            let previous_cost = prior.as_ref()
                .map(|p| money_from_decimal(p.opened_cost, &p.currency))
                .transpose().map_err(crate::error::internal)?;
            let cost = if after.is_zero() { previous_cost } else { price(&read(&o.cost)?) };
            if before == after && previous_cost == cost {
                continue;
            }
            let mut values = Values::new();
            let state = match (&prior, cost) {
                _ if missing_number => OpeningMissingNumber,
                _ if after < Decimal::ZERO => OpeningSourceNegative,
                (_, None) => OpeningInvalidCost,
                (None, _) if !occupied.insert(number.clone()) => OpeningOccupied,
                (None, _) => OpeningAdd,
                (Some(saved), Some(cost)) => {
                    let entry = store.get_by_id(receipt.id, saved.receipt_row, true).await?;
                    saved.correction(o, target, entry, after, cost, &mut values)?
                }
            };
            if !review.corrections {
                match state {
                    OpeningMissingNumber => return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-opening-key")),
                    OpeningSourceNegative => return Err(problem("server-connect-opening-negative", &number)),
                    OpeningOccupied => return Err(problem("server-connect-opening-occupied", &number)),
                    OpeningInvalidCost => return Err(problem("server-connect-opening-cost", &number)),
                    _ => {}
                }
            }
            review.lines.push(api::OpeningLine {
                source_row,
                number: number.clone(),
                goods: text(&read(&o.goods)?)?,
                batch: text(&read(&o.batch)?)?,
                quantity: format_decimal(&after),
                cost: cost.as_ref().map(money_to_proto),
                previous_quantity: prior.as_ref().map(|_| format_decimal(&before)).unwrap_or_default(),
                previous_cost: previous_cost.as_ref().map(money_to_proto),
                state: state.into(),
            });
            if !matches!(state, OpeningAdd | OpeningCorrect) {
                continue;
            }
            let cost = cost.ok_or_else(invalid)?;
            let mut plan = Plan::default();
            if state == OpeningAdd {
                let row = row.as_ref().ok_or_else(missing)?;
                let mut fields = Values::from([
                    (key, Cell::Text(number.clone())),
                    (need(&o.batch)?.id, read(&o.batch)?),
                    (
                        need(&o.card_start_date)?.id,
                        Cell::Temporal(review.date.clone()),
                    ),
                ]);
                for c in &o.copy {
                    fields.insert(
                        c.id,
                        row.cells
                            .get(&columns[&c.id])
                            .cloned()
                            .ok_or_else(invalid)?,
                    );
                }
                values.insert(need(&o.receipt_card)?.id, plan.push(card, None, fields));
                values.insert(
                    need(&o.receipt_start_date)?.id,
                    Cell::Temporal(review.date.clone()),
                );
                values.insert(need(&o.year_label)?.id, Cell::Text(review.label.clone()));
                values.insert(need(&o.receipt_quantity)?.id, Cell::Decimal(after));
                values.insert(need(&o.receipt_cost)?.id, Cell::Money(cost));
            }
            plan.push(receipt, prior.map(|p| p.receipt_row), values);
            if !review.corrections {
                let amount = cost.amount().checked_mul(after).ok_or_else(invalid)?;
                let value = round_money(IsoMoney::from_decimal(amount, cost.currency()), MoneyRounding::HalfUp);
                let sum = total.amount().checked_add(*value.amount()).ok_or_else(invalid)?;
                total = IsoMoney::from_decimal(sum, total.currency());
            }
            hash.update(source_row.to_be_bytes());
            hash.update(plan.digest(&definition));
            changes.insert(source_row, Change { plan, quantity: after, cost });
        }
        review.total = (!review.corrections).then(|| money_to_proto(&total));
        hash.update(review.encode_length_delimited_to_vec());
        review.digest = format!("{:x}", hash.finalize());
        Ok(Self {
            review,
            schema,
            definition,
            source,
            changes,
        })
    }

    pub async fn save(
        mut self,
        batch: &mut RowBatch<'_>,
        role: &str,
        actor: uuid::Uuid,
        preferences: &UserTablePreferences,
        request: &api::SaveOpeningRequest,
        relations: &mut HashMap<i64, std::sync::Arc<data::Relation>>,
    ) -> Result<api::Allowed> {
        if self.review.digest != request.digest {
            return Err(stale());
        }
        let mut selected: HashSet<_> = request.selected.iter().collect();
        if self.review.corrections == selected.is_empty()
            || selected.len() != request.selected.len()
        {
            return Err(invalid());
        }
        let period = need(&request.opening)?.period;
        let card_table = need(&self.definition.source)?.id;
        let mut result = api::Allowed::default();
        for line in self.review.lines {
            if self.review.corrections && !selected.remove(&line.source_row) {
                continue;
            }
            let Change { plan, quantity, cost } = self.changes.remove(&line.source_row).ok_or_else(invalid)?;
            for edit in &plan.edits {
                let action = if edit.row.is_some() {
                    action::UPDATE
                } else {
                    action::INSERT
                };
                rbac::authorize_catalogue_on(batch.connection(), role, edit.table.id, action)
                    .await?;
            }
            let written = plan
                .apply(
                    batch,
                    self.schema,
                    &self.definition,
                    actor,
                    preferences,
                    relations,
                )
                .await
                .map_err(|status| match status.code() {
                    Code::Aborted => status,
                    Code::AlreadyExists if line.state() == OpeningAdd => stale(),
                    code => crate::i18n::status_args(code, "server-connect-opening-save", &[
                        ("number", line.number.clone()), ("reason", status.message().into()),
                    ]),
                })?;
            if line.state() == OpeningAdd {
                let [card, receipt] = written.rows.as_slice() else {
                    return Err(invalid());
                };
                sqlx::query(
                    "INSERT INTO table_connection_openings
                     (period_id, card_table, source_table, source_row, card_row, receipt_table,
                      receipt_row, opened_quantity, opened_cost, currency)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                     ON CONFLICT DO NOTHING RETURNING source_row",
                )
                .bind(period).bind(card_table).bind(self.source).bind(line.source_row)
                .bind(card.row).bind(need(&receipt.table)?.id).bind(receipt.row)
                .bind(quantity).bind(cost.amount()).bind(cost.currency().iso_alpha_code)
                .fetch_optional(batch.connection()).await.map_err(database)?.ok_or_else(stale)?;
            } else {
                sqlx::query(
                    "UPDATE table_connection_openings SET opened_quantity = $4, opened_cost = $5
                     WHERE period_id = $1 AND card_table = $2 AND source_row = $3",
                )
                .bind(period).bind(card_table).bind(line.source_row)
                .bind(quantity).bind(cost.amount())
                .execute(batch.connection()).await.map_err(database)?;
            }
            result.rows.extend(written.rows);
        }
        if !selected.is_empty() || result.rows.is_empty() {
            return Err(invalid());
        }
        Ok(result)
    }
}
