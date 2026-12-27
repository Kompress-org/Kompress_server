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
    iso_money::{IsoMoney, money_to_proto},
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
    changes: Vec<Change>,
}

struct Change {
    source_row: i64,
    plan: Plan,
}

struct Prior {
    card: Record,
    receipt: Record,
    source_row: i64,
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

fn price(cell: &Cell, number: &str) -> Result<IsoMoney> {
    match cell {
        Cell::Money(value) if !value.amount().is_sign_negative() => Ok(*value),
        _ => Err(problem("server-connect-opening-cost", number)),
    }
}

async fn cards(
    store: &mut Store<'_>,
    table: i64,
    key: i64,
    target: bool,
) -> Result<BTreeMap<String, Record>> {
    let mut result = BTreeMap::new();
    let mut before = 0;
    loop {
        let page = store
            .rows(
                table,
                Filter {
                    page: Some((before, 500)),
                    include_retired: target,
                    ..Default::default()
                },
            )
            .await?;
        let Some(last) = page.last() else { break };
        before = last.id;
        for row in page {
            let number = text(row.cells.get(&key).ok_or_else(invalid)?)?;
            if number.trim().is_empty() {
                if target {
                    continue;
                }
                return Err(crate::i18n::status(
                    Code::FailedPrecondition,
                    "server-connect-opening-key",
                ));
            }
            if result.insert(number.clone(), row).is_some() {
                return Err(problem("server-connect-opening-occupied", &number));
            }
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
        store.relation(card.id).await?;
        let receipts = store.relation(receipt.id).await?;
        let currency = receipts
            .column(need(&o.receipt_cost)?.id)?
            .currency
            .as_deref()
            .ok_or_else(invalid)?;
        let (source, columns) =
            setup::previous_columns(store.db, previous, store.role, card, o).await?;
        let key = need(&o.number)?.id;
        let mut old = cards(store, source, columns[&key], false).await?;
        let mut current = cards(store, card.id, key, true).await?;
        let saved: Vec<(String, i64, i64, i64, i64, i64)> = sqlx::query_as(
            "SELECT number, source_table, source_row, card_row, receipt_table, receipt_row
             FROM table_connection_openings WHERE period_id = $1 AND card_table = $2",
        )
        .bind(request.period)
        .bind(card.id)
        .fetch_all(&mut *store.db)
        .await
        .map_err(database)?;
        review.corrections = !saved.is_empty();
        let mut prior = BTreeMap::new();
        let mut opened_sources = HashSet::new();
        let ids = saved.iter().map(|row| row.5).collect::<Vec<_>>();
        store.prefetch_ids(receipt.id, &ids, true).await?;
        for (number, source_table, source_row, card_id, receipt_table, id) in saved {
            if source_table != source || receipt_table != receipt.id {
                return Err(missing());
            }
            opened_sources.insert(source_row);
            let card = current
                .remove(&number)
                .filter(|r| r.id == card_id)
                .ok_or_else(missing)?;
            let receipt = store
                .get_by_id(receipt_table, id, true)
                .await?
                .ok_or_else(missing)?;
            if receipt.read(need(&o.receipt_card)?)?.link_id() != Some(card_id) {
                return Err(missing());
            }
            prior.insert(
                number,
                Prior {
                    card,
                    receipt,
                    source_row,
                },
            );
        }

        let mut changes = Vec::new();
        let mut hash = Sha256::new();
        hash.update(request.encode_length_delimited_to_vec());
        hash.update(source.to_be_bytes());
        let numbers = old
            .keys()
            .chain(prior.keys())
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        let mut total = common::iso_money::money_from_decimal(Decimal::ZERO, currency)
            .map_err(crate::error::internal)?;
        for number in numbers {
            let prior = prior.remove(&number);
            let row = old.remove(&number);
            let read = |field: &Option<api::Column>| -> Result<Cell> {
                let c = need(field)?;
                match &row {
                    Some(r) => r.cells.get(&columns[&c.id]).cloned().ok_or_else(invalid),
                    None => prior.as_ref().ok_or_else(missing)?.card.read(c),
                }
            };
            let after = if row.is_some() {
                quantity(&read(&o.quantity)?)?
            } else {
                Decimal::ZERO
            };
            if after < Decimal::ZERO {
                return Err(problem("server-connect-opening-negative", &number));
            }
            if prior.is_none() && after.is_zero() {
                continue;
            }
            if current.contains_key(&number) {
                return Err(problem("server-connect-opening-occupied", &number));
            }
            let mut line = api::OpeningLine {
                number: number.clone(),
                goods: text(&read(&o.goods)?)?,
                batch: text(&read(&o.batch)?)?,
                quantity: format_decimal(&after),
                ..Default::default()
            };
            let mut plan = Plan::default();
            let mut values = Values::new();
            let cost;
            let source_row;
            let id;
            if let Some(saved) = &prior {
                source_row = saved.source_row;
                if row.as_ref().is_some_and(|r| r.id != source_row) {
                    return Err(problem("server-connect-opening-occupied", &number));
                }
                let before = quantity(&saved.receipt.read(need(&o.receipt_quantity)?)?)?;
                let previous_cost = price(&saved.receipt.read(need(&o.receipt_cost)?)?, &number)?;
                cost = if after.is_zero() {
                    previous_cost
                } else {
                    price(&read(&o.cost)?, &number)?
                };
                if before == after && previous_cost == cost {
                    continue;
                }
                let balance = quantity(&saved.card.read(need(&o.quantity)?)?)?;
                let reserved = quantity(&saved.card.read(need(&o.reserved)?)?)?;
                let remaining = balance
                    .checked_sub(before)
                    .and_then(|v| v.checked_add(after))
                    .ok_or_else(invalid)?;
                line.state = if remaining < Decimal::ZERO {
                    OpeningNegative
                } else if remaining < reserved {
                    OpeningReserved
                } else {
                    OpeningCorrect
                }
                .into();
                line.previous_quantity = format_decimal(&before);
                line.previous_cost = Some(money_to_proto(&previous_cost));
                id = Some(saved.receipt.id);
            } else {
                let row = row.as_ref().ok_or_else(missing)?;
                source_row = row.id;
                if opened_sources.contains(&source_row) {
                    return Err(problem("server-connect-opening-occupied", &number));
                }
                cost = price(&read(&o.cost)?, &number)?;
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
                line.state = OpeningAdd.into();
                id = None;
            }
            line.cost = Some(money_to_proto(&cost));
            values.insert(need(&o.receipt_quantity)?.id, Cell::Decimal(after));
            values.insert(need(&o.receipt_cost)?.id, Cell::Money(cost));
            plan.push(receipt, id, values);
            if cost.currency() != total.currency() {
                return Err(invalid());
            }
            let amount = cost
                .amount()
                .checked_mul(after)
                .and_then(|v| total.amount().checked_add(v))
                .ok_or_else(invalid)?;
            total = IsoMoney::from_decimal(amount, total.currency());
            hash.update(source_row.to_be_bytes());
            hash.update(plan.digest(&definition));
            review.lines.push(line);
            changes.push(Change { source_row, plan });
        }
        review.total = Some(money_to_proto(&total));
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
        self,
        batch: &mut RowBatch<'_>,
        role: &str,
        actor: uuid::Uuid,
        preferences: &UserTablePreferences,
        request: &api::SaveOpeningRequest,
        relations: &mut HashMap<i64, std::sync::Arc<data::Relation>>,
    ) -> Result<api::Allowed> {
        if self.review.digest != request.digest {
            return Err(crate::i18n::status(
                Code::FailedPrecondition,
                "server-connect-review-stale",
            ));
        }
        let mut selected: HashSet<_> = request.selected.iter().collect();
        if self.review.corrections == selected.is_empty()
            || selected.len() != request.selected.len()
        {
            return Err(invalid());
        }
        let mut result = api::Allowed::default();
        for (line, change) in self.review.lines.into_iter().zip(self.changes) {
            if self.review.corrections && !selected.remove(&line.number) {
                continue;
            }
            if !matches!(line.state(), OpeningAdd | OpeningCorrect) {
                return Err(invalid());
            }
            for edit in &change.plan.edits {
                let action = if edit.row.is_some() {
                    action::UPDATE
                } else {
                    action::INSERT
                };
                rbac::authorize_catalogue_on(batch.connection(), role, edit.table.id, action)
                    .await?;
            }
            let written = change
                .plan
                .apply(
                    batch,
                    self.schema,
                    &self.definition,
                    actor,
                    preferences,
                    relations,
                )
                .await?;
            if line.state() == OpeningAdd {
                let [card, receipt] = written.rows.as_slice() else {
                    return Err(invalid());
                };
                sqlx::query(
                    "INSERT INTO table_connection_openings
                     (period_id, card_table, number, source_table, source_row, card_row, receipt_table, receipt_row)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"
                ).bind(need(&request.opening)?.period).bind(need(&card.table)?.id).bind(&line.number)
                .bind(self.source).bind(change.source_row).bind(card.row).bind(need(&receipt.table)?.id).bind(receipt.row)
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
