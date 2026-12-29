use super::*;
use crate::{
    catalog::repo::columns::StoredColumn, error::database, modules::connect_tables::transfer,
};
use common::{blueprint::LedgerPostingDirection, field_type::FieldType};
use sqlx::{PgConnection, types::Json};
use std::collections::HashMap;

fn slots(def: &mut api::Definition) -> Result<(&mut ct::Connection, [&mut ct::Column; 9])> {
    Ok((
        def.transfer.as_mut().ok_or_else(invalid)?,
        [
            def.state.as_mut().ok_or_else(invalid)?,
            def.posting.as_mut().ok_or_else(invalid)?,
            def.posting_order.as_mut().ok_or_else(invalid)?,
            def.issue_order.as_mut().ok_or_else(invalid)?,
            def.issue_card.as_mut().ok_or_else(invalid)?,
            def.issue_quantity.as_mut().ok_or_else(invalid)?,
            def.card_stock.as_mut().ok_or_else(invalid)?,
            def.card_number.as_mut().ok_or_else(invalid)?,
            def.card_product.as_mut().ok_or_else(invalid)?,
        ],
    ))
}

pub(super) fn visit(
    def: &mut api::Definition,
    mut f: impl FnMut(&mut ct::Table, Option<&mut i64>) -> Result<()>,
) -> Result<()> {
    let (mapping, columns) = slots(def)?;
    transfer::visit(mapping, &mut f)?;
    for column in columns {
        f(
            column.table.as_mut().ok_or_else(invalid)?,
            Some(&mut column.id),
        )?;
    }
    Ok(())
}

pub(super) struct Binding<'a> {
    pub order: &'a ct::Table,
    pub each: &'a ct::Column,
    pub target: &'a ct::Target,
    pub state: &'a ct::Column,
    pub posting: &'a ct::Column,
    pub posting_order: &'a ct::Column,
    pub issue_order: &'a ct::Column,
    pub issue_card: &'a ct::Column,
    pub issue_quantity: &'a ct::Column,
    pub stock: &'a ct::Column,
    pub number: &'a ct::Column,
    pub product: &'a ct::Column,
}

impl<'a> Binding<'a> {
    pub fn from(def: &'a api::Definition) -> Result<Self> {
        let mapping = need(&def.transfer)?;
        let [group] = mapping.groups.as_slice() else {
            return Err(invalid());
        };
        let [target] = group.targets.as_slice() else {
            return Err(invalid());
        };
        if def.ready_state.trim().is_empty()
            || def.issued_state.trim().is_empty()
            || def.ready_state == def.issued_state
            || mapping.follow
            || mapping.seal_source
            || !mapping.conditions.is_empty()
            || !mapping.year_dates.is_empty()
            || !group.through.is_empty()
            || group.each_of.is_some()
            || group.can_leave_out
            || group.link_back.is_some()
            || !target.can_create
            || group.main != target.key
            || !target.find.is_empty()
            || target.remember.is_some()
            || target.reached_by.is_some()
            || !target.on_seal.is_empty()
            || !target.on_issue.is_empty()
            || target.seal_date.is_some()
            || target.suggest_last
            || target.pairs.is_empty()
        {
            return Err(invalid());
        }
        Ok(Self {
            order: need(&mapping.source)?,
            each: need(&group.each)?,
            target,
            state: need(&def.state)?,
            posting: need(&def.posting)?,
            posting_order: need(&def.posting_order)?,
            issue_order: need(&def.issue_order)?,
            issue_card: need(&def.issue_card)?,
            issue_quantity: need(&def.issue_quantity)?,
            stock: need(&def.card_stock)?,
            number: need(&def.card_number)?,
            product: need(&def.card_product)?,
        })
    }

    fn validate(&self, def: &api::Definition, columns: &HashMap<i64, StoredColumn>) -> Result<()> {
        let field = |c: &ct::Column| columns.get(&c.id).ok_or_else(invalid);
        let state = field(self.state)?;
        let options = state.field_type.enum_ledger_options().ok_or_else(invalid)?;
        let card = field(self.stock)?.table_definition_id;
        let issue = need(&self.target.table)?.id;
        let lines = need(&self.each.table)?.id;
        let posting = field(self.posting)?;
        if state.table_definition_id != self.order.id
            || [&def.ready_state, &def.issued_state]
                .into_iter()
                .any(|value| options.position(value).is_none() || options.is_final(value))
            || options.default_option() == Some(def.issued_state.as_str())
            || posting.field_type != FieldType::Text
            || field(self.posting_order)?.table_definition_id != posting.table_definition_id
            || field(self.posting_order)?.linked_table_id != Some(self.order.id)
            || field(self.issue_order)?.linked_table_id != Some(self.order.id)
            || field(self.issue_card)?.linked_table_id != Some(card)
            || field(self.issue_quantity)?.field_type != FieldType::Numeric
            || field(self.stock)?.field_type != FieldType::Numeric
            || field(self.product)?.table_definition_id != card
            || field(self.number)?.table_definition_id != card
            || field(self.product)?.field_type != FieldType::Text
            || field(self.number)?.field_type != FieldType::Text
        {
            return Err(invalid());
        }
        for destination in [self.issue_order, self.issue_card, self.issue_quantity] {
            if field(destination)?.table_definition_id != issue
                || !self
                    .target
                    .pairs
                    .iter()
                    .any(|p| p.column.as_ref() == Some(destination))
            {
                return Err(invalid());
            }
        }
        for pair in &self.target.pairs {
            let destination = need(&pair.column)?;
            let value = need(&pair.value)?;
            if !value.only_when.is_empty() || pair.lock_empty {
                return Err(invalid());
            }
            match need(&value.kind)? {
                ct::value::Kind::SourceRecord(_) if destination == self.issue_order => {}
                ct::value::Kind::Source(c) if destination != self.issue_order => {
                    if (destination == self.issue_card || destination == self.issue_quantity)
                        && need(&c.table)?.id != lines
                    {
                        return Err(invalid());
                    }
                }
                _ => return Err(invalid()),
            }
        }
        Ok(())
    }

    async fn ledgers(&self, db: &mut PgConnection) -> Result<()> {
        // Do not approve a mapping whose issue no longer debits this exact card
        // or whose state writer no longer controls this order.
        let valid: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM table_definition_ledger_postings p
                JOIN table_definition_columns c ON c.id = p.target_column_id
                JOIN active_table_definitions t ON t.id = c.table_definition_id
                WHERE p.source_column_id = $1 AND p.link_column_id = $2 AND p.target_column_id = $3
                  AND p.direction = $4 AND p.date_column_id IS NULL
                  AND (t.lifecycle_policy->'nonnegative_ledger_columns') ? c.physical_name
             ) AND EXISTS (
                SELECT 1 FROM table_definition_ledger_postings
                WHERE source_column_id = $5 AND link_column_id = $6 AND target_column_id = $7
                  AND date_column_id IS NOT NULL
             )",
        )
        .bind(self.issue_quantity.id)
        .bind(self.issue_card.id)
        .bind(self.stock.id)
        .bind(LedgerPostingDirection::Subtract.as_str())
        .bind(self.posting.id)
        .bind(self.posting_order.id)
        .bind(self.state.id)
        .fetch_one(db)
        .await
        .map_err(database)?;
        if !valid {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(super) async fn resolve(
    db: &mut PgConnection,
    schema: i64,
    def: &mut api::Definition,
) -> Result<()> {
    let (mapping, mut columns) = slots(def)?;
    let fields = transfer::resolve(db, schema, mapping, &mut columns).await?;
    visit(
        def,
        |table, _| if table.global { Err(invalid()) } else { Ok(()) },
    )?;
    let binding = Binding::from(def)?;
    binding.validate(def, &fields)?;
    binding.ledgers(db).await
}

pub(super) async fn load(
    db: &mut PgConnection,
    schema: i64,
    order: Option<i64>,
) -> Result<Option<api::Definition>> {
    let stored: Option<Json<api::Definition>> = sqlx::query_scalar(
        "SELECT definition FROM warehouse_dispatch WHERE schema_id = $1 AND ($2::bigint IS NULL OR order_table = $2)"
    ).bind(schema).bind(order).fetch_optional(&mut *db).await.map_err(database)?;
    let Some(Json(mut def)) = stored else {
        return Ok(None);
    };
    resolve(db, schema, &mut def).await?;
    Ok(Some(def))
}
