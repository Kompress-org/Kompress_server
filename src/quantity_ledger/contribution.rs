use crate::catalog::shared::row_data::PhysicalRow;
use std::collections::HashMap;

use crate::column_types::money_calculation::ExactDecimalArithmetic;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use rust_decimal::Decimal;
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

pub async fn reconcile_script_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    script_id: i64,
    row_data: &PhysicalRow<String>,
    effects: &[QuantityLedgerEffect],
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
        let effect_index = i32::try_from(effect_index).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-67633a03aa19")
        })?;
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
            QuantityLedgerOperation::Subtract => {
                negate(effect.amount, target.quantity_type, &target.unit)?
            }
        };

        if let Some(previous) = existing.remove(&effect_index) {
            if same_target(&previous, &target) {
                let delta = subtract(
                    signed_amount,
                    previous.signed_amount,
                    target.quantity_type,
                    &target.unit,
                )?;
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
                    negate(
                        previous.signed_amount,
                        previous_target.quantity_type,
                        &previous_target.unit,
                    )?,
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
            negate(
                previous.signed_amount,
                previous_target.quantity_type,
                &previous_target.unit,
            )?,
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
            negate(
                contribution.signed_amount,
                target.quantity_type,
                &target.unit,
            )?,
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
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-f60bdc4d19c7",
            &[("v0", format!("{}", effect.target_table))],
        )
    })?;

    let foreign_key = link.display_name.clone();
    let row_id = row_data
        .get(&link.physical_name)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-12f3e2794a7a",
                &[("v0", format!("{}", foreign_key))],
            )
        })?
        .parse::<i64>()
        .map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7c907eacb149",
                &[("v0", format!("{}", foreign_key))],
            )
        })?;
    if row_id <= 0 {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-bd3a72c3c206",
            &[("v0", format!("{}", foreign_key))],
        ));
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
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-eb378d83d787",
            &[
                ("v0", format!("{}", resolved.target_table)),
                ("v1", format!("{}", effect.target_column)),
            ],
        )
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
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-eb378d83d787",
                &[
                    ("v0", format!("{}", resolved.target_table)),
                    ("v1", format!("{}", column_alias)),
                ],
            )
        })?;
    if !column.quantity_ledger {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-360d355cfa99",
            &[
                ("v0", format!("{}", resolved.target_table)),
                ("v1", format!("{}", column_alias)),
            ],
        ));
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d38fc7bae3cc",
            ));
        }
        return Ok((QuantityType::Integer, "unit".to_string()));
    }
    if field_type == "numeric" {
        if effect_currency.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-88550ac7f859",
            ));
        }
        return Ok((QuantityType::Decimal, "unit".to_string()));
    }
    if field_type == "money" {
        let currency = column_currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-1fe38155b1a7")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::failed_precondition)?;
        if effect_currency != Some(currency) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3be1318feacb",
                &[("v0", format!("{}", currency))],
            ));
        }
        return Ok((QuantityType::Money, currency.to_string()));
    }
    Err(crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-586fb112ebc2",
        &[
            ("v0", format!("{}", column.name)),
            ("v1", format!("{}", column.field_type)),
        ],
    ))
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
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-b819f795e35f",
                &[
                    ("v0", format!("{}", target.table_name)),
                    ("v1", format!("{}", target.row_id)),
                ],
            )
        })?;
    if deleted {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6447830af64f",
            &[
                ("v0", format!("{}", target.table_name)),
                ("v1", format!("{}", target.row_id)),
            ],
        ));
    }
    crate::tables_data::operations::row_versioning::require_archive_for_linked_table(
        tx,
        target.table_definition_id,
        target.row_id,
        version,
    )
    .await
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
    let positive = if target.quantity_type == QuantityType::Money {
        crate::column_types::money::money_from_decimal(delta, &target.unit)
            .map_err(Status::invalid_argument)?
            .is_positive()
    } else {
        delta.is_sign_positive()
    };
    let change = if positive {
        QuantityChange::Add(delta)
    } else {
        QuantityChange::Subtract(negate(delta, target.quantity_type, &target.unit)?)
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
    let entry = post_quantity_entry_in_transaction(tx, request).await?;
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

fn subtract(
    left: Decimal,
    right: Decimal,
    quantity_type: QuantityType,
    unit: &str,
) -> Result<Decimal, Status> {
    if quantity_type == QuantityType::Money {
        let left = crate::column_types::money::money_from_decimal(left, unit)
            .map_err(Status::invalid_argument)?;
        let right = crate::column_types::money::money_from_decimal(right, unit)
            .map_err(Status::invalid_argument)?;
        return Ok(*left.sub(right).map_err(Status::out_of_range)?.amount());
    }
    left.exact_sub(right)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-809bfc37da46"))
}

fn negate(value: Decimal, quantity_type: QuantityType, unit: &str) -> Result<Decimal, Status> {
    if quantity_type == QuantityType::Money {
        return Ok(*crate::column_types::money::money_from_decimal(value, unit)
            .map_err(Status::invalid_argument)?
            .negated()
            .amount());
    }
    subtract(Decimal::ZERO, value, quantity_type, unit)
}

fn stored_contribution_from_row(row: sqlx::postgres::PgRow) -> Result<StoredContribution, Status> {
    let quantity_type =
        QuantityType::from_code(row.try_get("quantity_type").map_err(internal_row_error)?)?;
    let unit: String = row.try_get("unit").map_err(internal_row_error)?;
    let signed_amount =
        super::ledger::read_quantity_amount(&row, "signed_amount", quantity_type, &unit)?;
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
