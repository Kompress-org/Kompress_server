use crate::catalog::shared::row_data::{PhysicalRow, ProjectedRow};
use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::komp_ac::table_definition::ColumnDefinition;
use rust_decimal::Decimal;
use crate::column_types::money_calculation::ExactDecimalArithmetic;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::script_support::link_resolution::LinkResolver;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::builtins::functions::{QuantityLedgerEffect, QuantityLedgerOperation};

use super::ledger::post_quantity_entry_in_transaction;
use super::{PostQuantityEntry, QuantityChange, QuantityType};

#[derive(Debug)]
struct StoredContribution {
    effect_index: i32,
    target_table_definition_id: i64,
    target_row_id: i64,
    target_physical_column: String,
    quantity_type: QuantityType,
    unit: String,
    signed_amount: Decimal,
}

struct ResolvedTarget {
    table_definition_id: i64,
    table_name: String,
    row_id: i64,
    physical_column: String,
    quantity_type: QuantityType,
    unit: String,
}

/// Tracks stock already written by the ordinary contribution reconciler. The
/// document coordinator must match every nonzero change before committing.
#[derive(Default)]
pub(crate) struct Reconciliation {
    projected_rows: BTreeSet<ProjectedRow>,
    pending: BTreeMap<String, ReconciledQuantity>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct ReconciledQuantity {
    pub before: Decimal,
    pub after: Decimal,
    pub delta: Decimal,
    pub entries: Vec<i64>,
}

impl Reconciliation {
    pub(crate) fn projected_rows(&self) -> impl Iterator<Item = &ProjectedRow> {
        self.projected_rows.iter()
    }

    pub(crate) fn finish(&self) -> Result<(), Status> {
        if self.pending.values().all(|change| change.delta.is_zero()) { return Ok(()); }
        Err(Status::failed_precondition("A quantity script changed valued stock without matching source facts; check the document's inventory mapping"))
    }

    pub(crate) fn merge(&mut self, other: Self) -> Result<(), Status> {
        self.projected_rows.extend(other.projected_rows);
        for (name, next) in other.pending {
            match self.pending.get_mut(&name) {
                Some(previous) => {
                    if previous.after != next.before { return Err(Status::data_loss("Quantity contributions have a discontinuous balance")); }
                    previous.after = next.after;
                    previous.delta = previous.delta.exact_add(next.delta).ok_or_else(|| Status::out_of_range("Quantity contribution overflow"))?;
                    previous.entries.extend(next.entries);
                }
                None => { self.pending.insert(name, next); }
            }
        }
        Ok(())
    }

    pub(crate) fn consume(&mut self, name: &str, before: Decimal, after: Decimal) -> Result<Option<ReconciledQuantity>, Status> {
        let change = self.pending.remove(name);
        if let Some(change) = &change {
            if change.before != before || change.after != after {
                return Err(Status::failed_precondition(format!(
                    "Document quantity scripts produce stock {} → {}, but inventory facts produce {before} → {after}; correct the mapping before saving", change.before, change.after
                )));
            }
        }
        Ok(change)
    }

    async fn apply(
        &mut self, tx: &mut Transaction<'_, Postgres>, profile: &str,
        target: &ResolvedTarget, delta: Decimal,
    ) -> Result<(), Status> {
        if !delta.is_zero() {
            self.projected_rows.insert(ProjectedRow { table_definition_id: target.table_definition_id, row_id: target.row_id });
        }
        let name = format!("column:{}:{}:{}", target.table_definition_id, target.row_id, target.physical_column);
        let request = PostQuantityEntry { profile_name: profile.into(), name: name.clone(), quantity_type: target.quantity_type,
            unit: target.unit.clone(), change: if delta.is_sign_negative() { QuantityChange::Subtract(negate(delta)?) } else { QuantityChange::Add(delta) } };
        let permit = crate::modules::inventory_valuation::source_quantity_permit(tx, &request).await?;
        let Some((permit, before)) = permit else {
            return apply_delta(tx, profile, target, delta, None).await.map(|_| ());
        };
        let posted = apply_delta(tx, profile, target, delta, Some(&permit)).await?;
        let after = posted.as_ref().map_or(before, |entry| entry.balance);
        let change = self.pending.entry(name).or_insert_with(|| ReconciledQuantity { before, after: before, delta: Decimal::ZERO, entries: vec![] });
        if change.after != before { return Err(Status::data_loss("Quantity contributions have a discontinuous balance")); }
        change.after = after;
        change.delta = change.delta.exact_add(delta).ok_or_else(|| Status::out_of_range("Quantity contribution overflow"))?;
        if let Some(posted) = posted { change.entries.push(posted.id); }
        Ok(())
    }
}

pub async fn reconcile_script_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    script_id: i64,
    row_data: &PhysicalRow<String>,
    effects: &[QuantityLedgerEffect],
    reconciliation: &mut Reconciliation,
) -> Result<(), Status> {
    let existing_rows = sqlx::query(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column, quantity_type, unit, signed_amount
           FROM quantity_ledger_script_contributions
           WHERE source_table_definition_id = $1
             AND source_row_id = $2
             AND script_id = $3
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .bind(script_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load quantity ledger contributions: {error}"
        ))
    })?;
    let mut existing = existing_rows
        .into_iter()
        .map(stored_contribution_from_row)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|contribution| (contribution.effect_index, contribution))
        .collect::<HashMap<_, _>>();

    for (effect_index, effect) in effects.iter().enumerate() {
        let effect_index = i32::try_from(effect_index)
            .map_err(|_| Status::invalid_argument("Too many quantity ledger effects"))?;
        let target = resolve_target(
            tx,
            profile_name,
            source_table_definition_id,
            row_data,
            effect,
        )
        .await?;
        let signed_amount = match effect.operation {
            QuantityLedgerOperation::Add => effect.amount,
            QuantityLedgerOperation::Subtract => negate(effect.amount)?,
        };

        if let Some(previous) = existing.remove(&effect_index) {
            if same_target(&previous, &target) {
                let delta = signed_amount
                    .exact_sub(previous.signed_amount)
                    .ok_or_else(|| Status::invalid_argument("Quantity contribution overflow"))?;
                reconciliation.apply(tx, profile_name, &target, delta).await?;
            } else {
                let previous_target = resolve_stored_target(
                    tx,
                    previous.target_table_definition_id,
                    previous.target_row_id,
                    previous.target_physical_column.clone(),
                    previous.quantity_type,
                    previous.unit.clone(),
                )
                .await?;
                reconciliation.apply(
                    tx,
                    profile_name,
                    &previous_target,
                    negate(previous.signed_amount)?,
                )
                .await?;
                reconciliation.apply(tx, profile_name, &target, signed_amount).await?;
            }
        } else {
            reconciliation.apply(tx, profile_name, &target, signed_amount).await?;
        }

        sqlx::query(
            r#"INSERT INTO quantity_ledger_script_contributions
               (source_table_definition_id, source_row_id, script_id, effect_index,
                target_table_definition_id, target_row_id, target_physical_column,
                quantity_type, unit, signed_amount)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
               ON CONFLICT (source_table_definition_id, source_row_id, script_id, effect_index)
               DO UPDATE SET
                   target_table_definition_id = EXCLUDED.target_table_definition_id,
                   target_row_id = EXCLUDED.target_row_id,
                   target_physical_column = EXCLUDED.target_physical_column,
                   quantity_type = EXCLUDED.quantity_type,
                   unit = EXCLUDED.unit,
                   signed_amount = EXCLUDED.signed_amount"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(script_id)
        .bind(effect_index)
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .bind(target.quantity_type.code())
        .bind(&target.unit)
        .bind(signed_amount)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to store quantity ledger contribution: {error}"
            ))
        })?;
    }

    for previous in existing.into_values() {
        let previous_target = resolve_stored_target(
            tx,
            previous.target_table_definition_id,
            previous.target_row_id,
            previous.target_physical_column,
            previous.quantity_type,
            previous.unit,
        )
        .await?;
        reconciliation.apply(
            tx,
            profile_name,
            &previous_target,
            negate(previous.signed_amount)?,
        )
        .await?;
        sqlx::query(
            r#"DELETE FROM quantity_ledger_script_contributions
               WHERE source_table_definition_id = $1
                 AND source_row_id = $2
                 AND script_id = $3
                 AND effect_index = $4"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(script_id)
        .bind(previous.effect_index)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to remove quantity ledger contribution: {error}"
            ))
        })?;
    }

    Ok(())
}

pub async fn reverse_row_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    reconciliation: &mut Reconciliation,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column, quantity_type, unit, signed_amount
           FROM quantity_ledger_script_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load quantity ledger contributions: {error}"
        ))
    })?;

    for row in rows {
        let contribution = stored_contribution_from_row(row)?;
        let target = resolve_stored_target(
            tx,
            contribution.target_table_definition_id,
            contribution.target_row_id,
            contribution.target_physical_column,
            contribution.quantity_type,
            contribution.unit,
        )
        .await?;
        reconciliation.apply(
            tx,
            profile_name,
            &target,
            negate(contribution.signed_amount)?,
        )
        .await?;
    }
    sqlx::query(
        r#"DELETE FROM quantity_ledger_script_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to remove quantity ledger contributions: {error}"
        ))
    })?;
    Ok(())
}

async fn resolve_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    row_data: &PhysicalRow<String>,
    effect: &QuantityLedgerEffect,
) -> Result<ResolvedTarget, Status> {
    // A quantity effect arrives straight from the running script, which is the
    // stored one, so both its arguments are real column names rather than the
    // aliases its author typed.
    let resolved = LinkResolver::load(tx, source_table_definition_id)
        .await
        .and_then(|resolver| resolver.resolve_stored(&effect.target_table))
        .map_err(tonic::Status::from)?;
    let link = resolved.link.ok_or_else(|| {
        Status::failed_precondition(format!(
            "Quantity ledger operation on '{}' must travel a link",
            effect.target_table
        ))
    })?;

    let foreign_key = link.display_name.clone();
    let row_id = row_data
        .get(&link.physical_name)
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Quantity ledger operation requires foreign key '{foreign_key}'"
            ))
        })?
        .parse::<i64>()
        .map_err(|_| {
            Status::failed_precondition(format!(
                "Foreign key '{foreign_key}' is not a valid row id"
            ))
        })?;
    if row_id <= 0 {
        return Err(Status::failed_precondition(format!(
            "Foreign key '{foreign_key}' must reference a row"
        )));
    }

    let row = sqlx::query(
        r#"SELECT target.id, target.table_name, target.columns,
                  column_meta.physical_name, column_meta.display_name,
                  column_meta.currency
           FROM table_definitions target
           JOIN schemas profile ON profile.id = target.schema_id
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = $2
           WHERE target.id = $1
             AND profile.name = $3"#,
    )
    .bind(resolved.target_table_id)
    .bind(&effect.target_column)
    .bind(profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve quantity ledger target: {error}"))
    })?
    .ok_or_else(|| {
        Status::failed_precondition(format!(
            "Quantity ledger target '{}.{}' does not exist",
            resolved.target_table, effect.target_column
        ))
    })?;

    let table_definition_id: i64 = row.try_get("id").map_err(internal_row_error)?;
    let table_name: String = row.try_get("table_name").map_err(internal_row_error)?;
    let columns: serde_json::Value = row.try_get("columns").map_err(internal_row_error)?;
    let currency: Option<String> = row.try_get("currency").map_err(internal_row_error)?;
    let physical_column: String = row.try_get("physical_name").map_err(internal_row_error)?;
    // The stored column definitions are the outward-facing ones, so the column
    // is found among them by the alias it currently carries.
    let column_alias: String = row.try_get("display_name").map_err(internal_row_error)?;
    let columns: Vec<ColumnDefinition> = serde_json::from_value(columns).map_err(|error| {
        crate::error::internal(format!(
            "Failed to parse quantity ledger target metadata: {error}"
        ))
    })?;
    let column = columns
        .iter()
        .find(|column| column.name == column_alias)
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Quantity ledger target '{}.{}' does not exist",
                resolved.target_table, column_alias
            ))
        })?;
    if !column.quantity_ledger {
        return Err(Status::failed_precondition(format!(
            "Column '{}.{}' is not quantity-ledger backed",
            resolved.target_table, column_alias
        )));
    }
    let (quantity_type, unit) = quantity_metadata(
        column,
        currency.as_deref(),
        effect.money_currency.as_deref(),
    )?;
    let target = ResolvedTarget {
        table_definition_id,
        table_name,
        row_id,
        physical_column,
        quantity_type,
        unit,
    };
    Ok(target)
}

async fn resolve_stored_target(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    physical_column: String,
    quantity_type: QuantityType,
    unit: String,
) -> Result<ResolvedTarget, Status> {
    let table_name =
        sqlx::query_scalar::<_, String>("SELECT table_name FROM table_definitions WHERE id = $1")
            .bind(table_definition_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to resolve stored quantity ledger target: {error}"
                ))
            })?;
    Ok(ResolvedTarget {
        table_definition_id,
        table_name,
        row_id,
        physical_column,
        quantity_type,
        unit,
    })
}

fn quantity_metadata(
    column: &ColumnDefinition,
    column_currency: Option<&str>,
    effect_currency: Option<&str>,
) -> Result<(QuantityType, String), Status> {
    let field_type = column.field_type.to_ascii_lowercase();
    if matches!(field_type.as_str(), "int" | "bigint") {
        if effect_currency.is_some() {
            return Err(Status::failed_precondition(
                "Money quantity cannot target an integer column",
            ));
        }
        return Ok((QuantityType::Integer, "unit".to_string()));
    }
    if field_type == "numeric" {
        if effect_currency.is_some() {
            return Err(Status::failed_precondition(
                "Money quantity cannot target a numeric column",
            ));
        }
        return Ok((QuantityType::Decimal, "unit".to_string()));
    }
    if field_type == "money" {
        let currency = column_currency
            .ok_or_else(|| Status::failed_precondition("Money quantity target has no currency"))?;
        crate::column_types::money::require_iso_currency_code(currency).map_err(Status::failed_precondition)?;
        if effect_currency != Some(currency) {
            return Err(Status::failed_precondition(format!(
                "Quantity effect currency does not match target currency {currency}"
            )));
        }
        return Ok((QuantityType::Money, currency.to_string()));
    }
    Err(Status::failed_precondition(format!(
        "Column '{}' has unsupported quantity type '{}'",
        column.name, column.field_type
    )))
}

async fn lock_target_row(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTarget,
) -> Result<(), Status> {
    let sql = format!(
        "SELECT deleted, version FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name)
    );
    let (deleted, version) = sqlx::query_as::<_, (bool, i64)>(sqlx::AssertSqlSafe(sql))
        .bind(target.row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to lock quantity ledger target row: {error}"
            ))
        })?
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Quantity ledger target row '{}.{}' does not exist",
                target.table_name, target.row_id
            ))
        })?;
    if deleted {
        return Err(Status::failed_precondition(format!(
            "Quantity ledger target row '{}.{}' is deleted",
            target.table_name, target.row_id
        )));
    }
    crate::tables_data::operations::row_versioning::require_archive_for_linked_table(
        tx, target.table_definition_id, target.row_id, version,
    ).await
}

async fn apply_delta(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTarget,
    delta: Decimal,
    permit: Option<&crate::modules::inventory_valuation::LedgerPermit>,
) -> Result<Option<super::QuantityLedgerEntry>, Status> {
    if delta.is_zero() {
        return Ok(None);
    }
    lock_target_row(tx, profile_name, target).await?;
    let change = if delta.is_sign_positive() {
        QuantityChange::Add(delta)
    } else {
        QuantityChange::Subtract(negate(delta)?)
    };
    let request = PostQuantityEntry {
            profile_name: profile_name.to_string(),
            name: format!(
                "column:{}:{}:{}",
                target.table_definition_id, target.row_id, target.physical_column
            ),
            quantity_type: target.quantity_type,
            unit: target.unit.clone(),
            change,
        };
    let entry = match permit {
        Some(permit) => super::ledger::post_inventory_quantity_in_transaction(tx, request, permit).await?,
        None => post_quantity_entry_in_transaction(tx, request).await?,
    };
    let sql = format!(
        "UPDATE {}.{} SET {} = $1 WHERE id = $2",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name),
        quote_identifier(&target.physical_column)
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(entry.balance)
        .bind(target.row_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to project quantity ledger balance: {error}"
            ))
        })?;
    enqueue_search_index_job(
        tx,
        profile_name,
        &target.table_name,
        target.row_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to persist quantity target indexing job: {error}"
        ))
    })?;
    Ok(Some(entry))
}

pub(crate) async fn apply_valued_column(
    tx: &mut Transaction<'_, Postgres>, profile: &str, table: i64, row: i64,
    column: String, quantity_type: QuantityType, unit: String, delta: Decimal,
    permit: &crate::modules::inventory_valuation::LedgerPermit,
) -> Result<Option<super::QuantityLedgerEntry>, Status> {
    let target = resolve_stored_target(tx, table, row, column, quantity_type, unit).await?;
    apply_delta(tx, profile, &target, delta, Some(permit)).await
}

fn same_target(previous: &StoredContribution, target: &ResolvedTarget) -> bool {
    previous.target_table_definition_id == target.table_definition_id
        && previous.target_row_id == target.row_id
        && previous.target_physical_column == target.physical_column
        && previous.quantity_type == target.quantity_type
        && previous.unit == target.unit
}

fn negate(value: Decimal) -> Result<Decimal, Status> {
    Decimal::ZERO
        .exact_sub(value)
        .ok_or_else(|| Status::invalid_argument("Quantity contribution overflow"))
}

fn stored_contribution_from_row(row: sqlx::postgres::PgRow) -> Result<StoredContribution, Status> {
    let quantity_type = QuantityType::from_code(row.try_get("quantity_type").map_err(internal_row_error)?)?;
    let unit: String = row.try_get("unit").map_err(internal_row_error)?;
    let signed_amount = super::ledger::read_quantity_amount(&row, "signed_amount", quantity_type, &unit)?;
    Ok(StoredContribution {
        effect_index: row.try_get("effect_index").map_err(internal_row_error)?,
        target_table_definition_id: row
            .try_get("target_table_definition_id")
            .map_err(internal_row_error)?,
        target_row_id: row.try_get("target_row_id").map_err(internal_row_error)?,
        target_physical_column: row
            .try_get("target_physical_column")
            .map_err(internal_row_error)?,
        quantity_type,
        unit,
        signed_amount,
    })
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to read quantity ledger contribution: {error}"
    ))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
