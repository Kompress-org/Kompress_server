use std::collections::HashMap;

use common::proto::komp_ac::table_definition::{BooleanLedgerOperator, ColumnDefinition};
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::script_support::link_resolution::LinkResolver;
use crate::steel::builtins::functions::{
    BooleanLedgerEffect, QuantityEffect, QuantityEffectOperation,
};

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

pub async fn reconcile_script_quantity_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    script_id: i64,
    row_data: &HashMap<String, String>,
    effects: &[QuantityEffect],
    boolean_effects: &[BooleanLedgerEffect],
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
            QuantityEffectOperation::Add => effect.amount,
            QuantityEffectOperation::Subtract => negate(effect.amount)?,
        };

        if let Some(previous) = existing.remove(&effect_index) {
            if same_target(&previous, &target) {
                let delta = signed_amount
                    .checked_sub(previous.signed_amount)
                    .ok_or_else(|| Status::invalid_argument("Quantity contribution overflow"))?;
                apply_delta(tx, profile_name, &target, delta).await?;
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
                apply_delta(
                    tx,
                    profile_name,
                    &previous_target,
                    negate(previous.signed_amount)?,
                )
                .await?;
                apply_delta(tx, profile_name, &target, signed_amount).await?;
            }
        } else {
            apply_delta(tx, profile_name, &target, signed_amount).await?;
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
        apply_delta(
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

    reconcile_boolean_effects(
        tx,
        profile_name,
        source_table_definition_id,
        source_row_id,
        script_id,
        row_data,
        boolean_effects,
    )
    .await
}

pub async fn reverse_row_quantity_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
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
        apply_delta(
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
    reverse_boolean_effects(
        tx,
        profile_name,
        source_table_definition_id,
        source_row_id,
    )
    .await
}

async fn resolve_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    row_data: &HashMap<String, String>,
    effect: &QuantityEffect,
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
        .get(&foreign_key)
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
    lock_target_row(tx, profile_name, &target).await?;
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
        if effect_currency.is_some_and(|effect_currency| effect_currency != currency) {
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
        "SELECT deleted FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name)
    );
    let deleted = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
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
    Ok(())
}

async fn apply_delta(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTarget,
    delta: Decimal,
) -> Result<(), Status> {
    if delta.is_zero() {
        return Ok(());
    }
    lock_target_row(tx, profile_name, target).await?;
    let change = if delta.is_sign_positive() {
        QuantityChange::Add(delta)
    } else {
        QuantityChange::Subtract(negate(delta)?)
    };
    let entry = post_quantity_entry_in_transaction(
        tx,
        PostQuantityEntry {
            profile_name: profile_name.to_string(),
            name: format!(
                "column:{}:{}:{}",
                target.table_definition_id, target.row_id, target.physical_column
            ),
            quantity_type: target.quantity_type,
            unit: target.unit.clone(),
            change,
        },
    )
    .await?;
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
    Ok(())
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
        .checked_sub(value)
        .ok_or_else(|| Status::invalid_argument("Quantity contribution overflow"))
}

fn stored_contribution_from_row(row: sqlx::postgres::PgRow) -> Result<StoredContribution, Status> {
    Ok(StoredContribution {
        effect_index: row.try_get("effect_index").map_err(internal_row_error)?,
        target_table_definition_id: row
            .try_get("target_table_definition_id")
            .map_err(internal_row_error)?,
        target_row_id: row.try_get("target_row_id").map_err(internal_row_error)?,
        target_physical_column: row
            .try_get("target_physical_column")
            .map_err(internal_row_error)?,
        quantity_type: QuantityType::from_code(
            row.try_get("quantity_type").map_err(internal_row_error)?,
        )?,
        unit: row.try_get("unit").map_err(internal_row_error)?,
        signed_amount: row.try_get("signed_amount").map_err(internal_row_error)?,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BooleanTarget {
    table_definition_id: i64,
    table_name: String,
    row_id: i64,
    physical_column: String,
    operator: BooleanLedgerOperator,
}

async fn reconcile_boolean_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    script_id: i64,
    row_data: &HashMap<String, String>,
    effects: &[BooleanLedgerEffect],
) -> Result<(), Status> {
    let existing_rows = sqlx::query(
        r#"SELECT effect_index, target_table_definition_id, target_row_id,
                  target_physical_column
           FROM boolean_ledger_script_contributions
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
        crate::error::internal(format!("Failed to load Boolean ledger contributions: {error}"))
    })?;
    let mut existing = existing_rows
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get::<i32, _>("effect_index").map_err(internal_row_error)?,
                (
                    row.try_get::<i64, _>("target_table_definition_id")
                        .map_err(internal_row_error)?,
                    row.try_get::<i64, _>("target_row_id").map_err(internal_row_error)?,
                    row.try_get::<String, _>("target_physical_column")
                        .map_err(internal_row_error)?,
                ),
            ))
        })
        .collect::<Result<HashMap<_, _>, Status>>()?;
    let mut touched = Vec::<BooleanTarget>::new();

    for (effect_index, effect) in effects.iter().enumerate() {
        let effect_index = i32::try_from(effect_index)
            .map_err(|_| Status::invalid_argument("Too many Boolean ledger effects"))?;
        let target = resolve_boolean_target(
            tx,
            profile_name,
            source_table_definition_id,
            row_data,
            effect,
        )
        .await?;
        if let Some((previous_definition_id, previous_row_id, previous_column)) =
            existing.remove(&effect_index)
            && (previous_definition_id != target.table_definition_id
                || previous_row_id != target.row_id
                || previous_column != target.physical_column)
        {
            let previous = resolve_stored_boolean_target(
                tx,
                profile_name,
                previous_definition_id,
                previous_row_id,
                previous_column,
            )
            .await?;
            push_boolean_target(&mut touched, previous);
        }

        sqlx::query(
            r#"INSERT INTO boolean_ledger_script_contributions
               (source_table_definition_id, source_row_id, script_id, effect_index,
                target_table_definition_id, target_row_id, target_physical_column, value)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
               ON CONFLICT (source_table_definition_id, source_row_id, script_id, effect_index)
               DO UPDATE SET
                   target_table_definition_id = EXCLUDED.target_table_definition_id,
                   target_row_id = EXCLUDED.target_row_id,
                   target_physical_column = EXCLUDED.target_physical_column,
                   value = EXCLUDED.value"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(script_id)
        .bind(effect_index)
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .bind(effect.value)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store Boolean ledger contribution: {error}"))
        })?;
        push_boolean_target(&mut touched, target);
    }

    for (effect_index, (target_definition_id, target_row_id, target_column)) in existing {
        let target = resolve_stored_boolean_target(
            tx,
            profile_name,
            target_definition_id,
            target_row_id,
            target_column,
        )
        .await?;
        sqlx::query(
            r#"DELETE FROM boolean_ledger_script_contributions
               WHERE source_table_definition_id = $1
                 AND source_row_id = $2
                 AND script_id = $3
                 AND effect_index = $4"#,
        )
        .bind(source_table_definition_id)
        .bind(source_row_id)
        .bind(script_id)
        .bind(effect_index)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to remove Boolean ledger contribution: {error}"))
        })?;
        push_boolean_target(&mut touched, target);
    }

    for target in touched {
        project_boolean_target(tx, profile_name, &target).await?;
    }
    Ok(())
}

async fn reverse_boolean_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
) -> Result<(), Status> {
    let rows = sqlx::query(
        r#"SELECT target_table_definition_id, target_row_id, target_physical_column
           FROM boolean_ledger_script_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load Boolean ledger contributions: {error}"))
    })?;
    let mut touched = Vec::new();
    for row in rows {
        let target = resolve_stored_boolean_target(
            tx,
            profile_name,
            row.try_get("target_table_definition_id").map_err(internal_row_error)?,
            row.try_get("target_row_id").map_err(internal_row_error)?,
            row.try_get("target_physical_column").map_err(internal_row_error)?,
        )
        .await?;
        push_boolean_target(&mut touched, target);
    }
    sqlx::query(
        r#"DELETE FROM boolean_ledger_script_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
    )
    .bind(source_table_definition_id)
    .bind(source_row_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to remove Boolean ledger contributions: {error}"))
    })?;
    for target in touched {
        project_boolean_target(tx, profile_name, &target).await?;
    }
    Ok(())
}

async fn resolve_boolean_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    row_data: &HashMap<String, String>,
    effect: &BooleanLedgerEffect,
) -> Result<BooleanTarget, Status> {
    let resolved = LinkResolver::load(tx, source_table_definition_id)
        .await
        .and_then(|resolver| resolver.resolve_stored(&effect.target_table))
        .map_err(Status::from)?;
    let link = resolved.link.ok_or_else(|| {
        Status::failed_precondition(format!(
            "Boolean ledger operation on '{}' must travel a link",
            effect.target_table
        ))
    })?;
    let row_id = row_data
        .get(&link.display_name)
        .ok_or_else(|| {
            Status::failed_precondition(format!(
                "Boolean ledger operation requires foreign key '{}'",
                link.display_name
            ))
        })?
        .parse::<i64>()
        .map_err(|_| Status::failed_precondition("Boolean ledger foreign key is invalid"))?;
    if row_id <= 0 {
        return Err(Status::failed_precondition(
            "Boolean ledger foreign key must reference a row",
        ));
    }
    resolve_boolean_target_metadata(
        tx,
        profile_name,
        resolved.target_table_id,
        row_id,
        &effect.target_column,
    )
    .await
}

async fn resolve_stored_boolean_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    physical_column: String,
) -> Result<BooleanTarget, Status> {
    resolve_boolean_target_metadata(
        tx,
        profile_name,
        table_definition_id,
        row_id,
        &physical_column,
    )
    .await
}

async fn resolve_boolean_target_metadata(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    physical_column: &str,
) -> Result<BooleanTarget, Status> {
    let row = sqlx::query(
        r#"SELECT target.table_name, target.columns, column_meta.display_name
           FROM table_definitions target
           JOIN schemas profile ON profile.id = target.schema_id
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = $2
           WHERE target.id = $1 AND profile.name = $3"#,
    )
    .bind(table_definition_id)
    .bind(physical_column)
    .bind(profile_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve Boolean ledger target: {error}"))
    })?
    .ok_or_else(|| Status::failed_precondition("Boolean ledger target no longer exists"))?;
    let table_name: String = row.try_get("table_name").map_err(internal_row_error)?;
    let display_name: String = row.try_get("display_name").map_err(internal_row_error)?;
    let columns: serde_json::Value = row.try_get("columns").map_err(internal_row_error)?;
    let columns: Vec<ColumnDefinition> = serde_json::from_value(columns).map_err(|error| {
        crate::error::internal(format!("Failed to parse Boolean ledger metadata: {error}"))
    })?;
    let column = columns
        .iter()
        .find(|column| column.name == display_name)
        .ok_or_else(|| Status::failed_precondition("Boolean ledger column no longer exists"))?;
    if !column.quantity_ledger || !column.field_type.eq_ignore_ascii_case("boolean") {
        return Err(Status::failed_precondition(format!(
            "Column '{}.{}' is not Boolean-ledger backed",
            table_name, display_name
        )));
    }
    let operator = BooleanLedgerOperator::try_from(column.boolean_ledger_operator)
        .map_err(|_| Status::failed_precondition("Boolean ledger operator is invalid"))?;
    if !matches!(operator, BooleanLedgerOperator::Any | BooleanLedgerOperator::All) {
        return Err(Status::failed_precondition(
            "Boolean ledger operator must be ANY or ALL",
        ));
    }
    let target = BooleanTarget {
        table_definition_id,
        table_name,
        row_id,
        physical_column: physical_column.to_string(),
        operator,
    };
    lock_boolean_target(tx, profile_name, &target).await?;
    Ok(target)
}

async fn lock_boolean_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &BooleanTarget,
) -> Result<(), Status> {
    let sql = format!(
        "SELECT deleted FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name)
    );
    let deleted = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(target.row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to lock Boolean ledger target: {error}"))
        })?
        .ok_or_else(|| Status::failed_precondition("Boolean ledger target row does not exist"))?;
    if deleted {
        return Err(Status::failed_precondition(
            "Boolean ledger target row is deleted",
        ));
    }
    Ok(())
}

async fn project_boolean_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &BooleanTarget,
) -> Result<(), Status> {
    let aggregate = match target.operator {
        BooleanLedgerOperator::Any => "BOOL_OR(value)",
        BooleanLedgerOperator::All => "BOOL_AND(value)",
        BooleanLedgerOperator::Unspecified => {
            return Err(Status::failed_precondition("Boolean ledger operator is missing"));
        }
    };
    let sql = format!(
        r#"SELECT COALESCE({aggregate}, FALSE)
           FROM boolean_ledger_script_contributions
           WHERE target_table_definition_id = $1
             AND target_row_id = $2
             AND target_physical_column = $3"#
    );
    let value = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
        .bind(target.table_definition_id)
        .bind(target.row_id)
        .bind(&target.physical_column)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to aggregate Boolean ledger: {error}"))
        })?;
    let update = format!(
        "UPDATE {}.{} SET {} = $1 WHERE id = $2",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name),
        quote_identifier(&target.physical_column)
    );
    sqlx::query(sqlx::AssertSqlSafe(update))
        .bind(value)
        .bind(target.row_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to project Boolean ledger value: {error}"))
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
        crate::error::internal(format!("Failed to persist Boolean target indexing job: {error}"))
    })?;
    Ok(())
}

fn push_boolean_target(targets: &mut Vec<BooleanTarget>, target: BooleanTarget) {
    if !targets.iter().any(|existing| existing == &target) {
        targets.push(target);
    }
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to read quantity ledger contribution: {error}"
    ))
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}
