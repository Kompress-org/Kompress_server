use common::field_type::FieldType;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use std::collections::HashMap;

use crate::table_definition::models::ColumnDeclaration;
use rust_decimal::Decimal;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::column_types::money::IsoMoney;
use crate::column_types::stored_decimal::StoredDecimal;
use crate::script_support::link_resolution::LinkResolver;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::builtins::functions::{
    QuantityLedgerEffect, QuantityLedgerOperation, ScriptLedgerAmount,
};

use super::super::{ContributionOrigin, TouchedTargets};
use super::ledger::{post_column_money_entry, post_quantity_entry_in_transaction};
use super::model::{LedgerSource, QuantityType};
use super::{MoneyChange, MoneyEntry, QuantityChange, QuantityEntry, QuantityKind};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Contribution {
    Money(IsoMoney),
    Quantity {
        kind: QuantityKind,
        unit: String,
        amount: Decimal,
    },
}

impl Contribution {
    fn quantity_type(&self) -> QuantityType {
        match self {
            Self::Money(_) => QuantityType::Money,
            Self::Quantity { kind, .. } => match kind {
                QuantityKind::Integer => QuantityType::Integer,
                QuantityKind::Decimal => QuantityType::Decimal,
            },
        }
    }

    fn unit(&self) -> &str {
        match self {
            Self::Money(money) => money.currency().iso_alpha_code,
            Self::Quantity { unit, .. } => unit,
        }
    }

    fn storage_amount(&self) -> Decimal {
        match self {
            Self::Money(money) => *money.amount(),
            Self::Quantity { amount, .. } => *amount,
        }
    }

    fn is_zero(&self) -> bool {
        match self {
            Self::Money(money) => money.is_zero(),
            Self::Quantity { amount, .. } => amount.is_zero(),
        }
    }

    fn negate(&self) -> Self {
        match self {
            Self::Money(money) => Self::Money(-*money),
            Self::Quantity { kind, unit, amount } => Self::Quantity {
                kind: *kind,
                unit: unit.clone(),
                amount: -*amount,
            },
        }
    }
}

#[derive(Debug)]
struct StoredContribution {
    entry_id: Option<i64>,
    effect_index: i32,
    target_table_definition_id: i64,
    target_row_id: i64,
    target_physical_column: String,
    signed_amount: Contribution,
}

struct ResolvedTarget {
    table_definition_id: i64,
    table_name: String,
    row_id: i64,
    physical_column: String,
    contribution: Contribution,
}

pub(crate) async fn reconcile_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    source_row_revision: i64,
    origin: ContributionOrigin,
    row_data: &PhysicalRow<Cell>,
    effects: &[QuantityLedgerEffect],
    touched: &mut TouchedTargets,
) -> Result<(), Status> {
    let existing_rows = sqlx::query_as!(
        StoredContributionRow,
        r#"SELECT script_id, effect_index, target_table_definition_id, target_row_id,
                  target_physical_column, quantity_type, unit,
                  signed_amount AS "signed_amount: StoredDecimal", entry_id
           FROM quantity_ledger_contributions
           WHERE source_table_definition_id = $1
             AND source_row_id = $2
             AND script_id IS NOT DISTINCT FROM $3
             AND posting_column_id IS NOT DISTINCT FROM $4
           FOR UPDATE"#,
        source_table_definition_id,
        source_row_id,
        origin.script_id(),
        origin.posting_column_id(),
    )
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
        let source = ledger_source(
            source_table_definition_id,
            source_row_id,
            source_row_revision,
            origin.script_id(),
            effect_index,
        );
        let target = resolve_target(
            tx,
            profile_name,
            source_table_definition_id,
            source_row_id,
            row_data,
            effect,
        )
        .await?;
        let signed_amount = match effect.operation {
            QuantityLedgerOperation::Add => target.contribution.clone(),
            QuantityLedgerOperation::Subtract => target.contribution.negate(),
        };

        let entry_id = if let Some(previous) = existing.remove(&effect_index) {
            if same_target(&previous, &target) {
                if signed_amount == previous.signed_amount {
                    previous.entry_id
                } else if let Some(entry_id) = previous.entry_id {
                    apply_delta(
                        tx,
                        profile_name,
                        &target,
                        previous.signed_amount.negate(),
                        Some(entry_id),
                        &source,
                        touched,
                    )
                    .await?;
                    apply_delta(
                        tx,
                        profile_name,
                        &target,
                        signed_amount.clone(),
                        Some(entry_id),
                        &source,
                        touched,
                    )
                    .await?;
                    Some(entry_id)
                } else {
                    apply_delta(tx, profile_name, &target, signed_amount.clone(), None, &source, touched).await?
                }
            } else {
                let previous_target = resolve_stored_target(
                    tx,
                    previous.target_table_definition_id,
                    previous.target_row_id,
                    previous.target_physical_column.clone(),
                    previous.signed_amount.clone(),
                )
                .await?;
                if let Some(entry_id) = previous.entry_id {
                    apply_delta(
                        tx,
                        profile_name,
                        &previous_target,
                        previous.signed_amount.negate(),
                        Some(entry_id),
                        &source,
                        touched,
                    )
                    .await?;
                }
                apply_delta(tx, profile_name, &target, signed_amount.clone(), None, &source, touched).await?
            }
        } else {
            apply_delta(tx, profile_name, &target, signed_amount.clone(), None, &source, touched).await?
        };

        sqlx::query!(
            r#"INSERT INTO quantity_ledger_contributions
               (source_table_definition_id, source_row_id, script_id, posting_column_id,
                effect_index, target_table_definition_id, target_row_id, target_physical_column,
                quantity_type, unit, signed_amount, entry_id)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
               ON CONFLICT ON CONSTRAINT quantity_ledger_contributions_key
               DO UPDATE SET
                   target_table_definition_id = EXCLUDED.target_table_definition_id,
                   target_row_id = EXCLUDED.target_row_id,
                   target_physical_column = EXCLUDED.target_physical_column,
                   quantity_type = EXCLUDED.quantity_type,
                   unit = EXCLUDED.unit,
                   signed_amount = EXCLUDED.signed_amount,
                   entry_id = EXCLUDED.entry_id"#,
            source_table_definition_id,
            source_row_id,
            origin.script_id(),
            origin.posting_column_id(),
            effect_index,
            target.table_definition_id,
            target.row_id,
            &target.physical_column,
            signed_amount.quantity_type().code(),
            signed_amount.unit(),
            signed_amount.storage_amount(),
            entry_id,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to store quantity ledger contribution: {error}"
            ))
        })?;
    }

    for previous in existing.into_values() {
        let source = ledger_source(
            source_table_definition_id,
            source_row_id,
            source_row_revision,
            origin.script_id(),
            previous.effect_index,
        );
        let previous_target = resolve_stored_target(
            tx,
            previous.target_table_definition_id,
            previous.target_row_id,
            previous.target_physical_column,
            previous.signed_amount.clone(),
        )
        .await?;
        if let Some(entry_id) = previous.entry_id {
            apply_delta(
                tx,
                profile_name,
                &previous_target,
                previous.signed_amount.negate(),
                Some(entry_id),
                &source,
                touched,
            )
            .await?;
        }
        sqlx::query!(
            r#"DELETE FROM quantity_ledger_contributions
               WHERE source_table_definition_id = $1
                 AND source_row_id = $2
                 AND script_id IS NOT DISTINCT FROM $3
                 AND posting_column_id IS NOT DISTINCT FROM $4
                 AND effect_index = $5"#,
            source_table_definition_id,
            source_row_id,
            origin.script_id(),
            origin.posting_column_id(),
            previous.effect_index,
        )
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

pub(crate) async fn reverse_row_effects(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    source_row_revision: i64,
    touched: &mut TouchedTargets,
) -> Result<(), Status> {
    let rows = sqlx::query_as!(
        StoredContributionRow,
        r#"SELECT script_id, effect_index, target_table_definition_id, target_row_id,
                  target_physical_column, quantity_type, unit,
                  signed_amount AS "signed_amount: StoredDecimal", entry_id
           FROM quantity_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2
           FOR UPDATE"#,
        source_table_definition_id,
        source_row_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to load quantity ledger contributions: {error}"
        ))
    })?;

    for row in rows {
        let script_id = row.script_id;
        let contribution = stored_contribution_from_row(row)?;
        let source = ledger_source(
            source_table_definition_id,
            source_row_id,
            source_row_revision,
            script_id,
            contribution.effect_index,
        );
        let target = resolve_stored_target(
            tx,
            contribution.target_table_definition_id,
            contribution.target_row_id,
            contribution.target_physical_column,
            contribution.signed_amount.clone(),
        )
        .await?;
        if let Some(entry_id) = contribution.entry_id {
            // The source is already soft-deleted. Reverse its own balance in
            // the ledger without writing a projection back to a deleted row.
            if (target.table_definition_id, target.row_id) == (source_table_definition_id, source_row_id) {
                post_delta(tx, profile_name, &target, contribution.signed_amount.negate(), Some(entry_id), &source).await?;
                continue;
            }
            apply_delta(
                tx,
                profile_name,
                &target,
                contribution.signed_amount.negate(),
                Some(entry_id),
                &source,
                touched,
            )
            .await?;
        }
    }
    sqlx::query!(
        r#"DELETE FROM quantity_ledger_contributions
           WHERE source_table_definition_id = $1 AND source_row_id = $2"#,
        source_table_definition_id,
        source_row_id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!(
            "Failed to remove quantity ledger contributions: {error}"
        ))
    })?;
    Ok(())
}

/// Where a ledger entry came from. Only a script's entries name the script
/// and which of its effects made them.
fn ledger_source(
    table_definition_id: i64,
    row_id: i64,
    row_revision: i64,
    script_id: Option<i64>,
    effect_index: i32,
) -> LedgerSource {
    LedgerSource {
        table_definition_id,
        row_id,
        row_revision,
        script_id,
        effect_index: script_id.map(|_| effect_index),
    }
}

async fn resolve_target(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    source_table_definition_id: i64,
    source_row_id: i64,
    row_data: &PhysicalRow<Cell>,
    effect: &QuantityLedgerEffect,
) -> Result<ResolvedTarget, Status> {
    let resolver = LinkResolver::load(tx, source_table_definition_id).await.map_err(Status::from)?;
    let resolved = match &effect.target_link {
        Some(physical) => resolver.resolve_stored(physical).map_err(Status::from)?,
        None => resolver.own_table(),
    };
    let row_id = if let Some(link) = &resolved.link {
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
            .link_id()
            .ok_or_else(|| {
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
        row_id
    } else {
        source_row_id
    };

    let row = sqlx::query!(
        r#"SELECT target.id, target.table_name, target.columns,
                  column_meta.physical_name, column_meta.display_name,
                  column_meta.currency
           FROM table_definitions target
           JOIN schemas profile ON profile.id = target.schema_id
           JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = $2
           WHERE target.id = $1
             AND profile.name = $3
             AND target.deleted = FALSE"#,
        resolved.target_table_id,
        &effect.target_column,
        profile_name,
    )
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

    let table_definition_id: i64 = row.id;
    let table_name: String = row.table_name;
    let columns: serde_json::Value = row.columns;
    let currency: Option<String> = row.currency;
    let physical_column: String = row.physical_name;
    // The stored column definitions are the outward-facing ones, so the column
    // is found among them by the alias it currently carries.
    let column_alias: String = row.display_name;
    let columns: Vec<ColumnDeclaration> = crate::table_script::validation::read_columns(columns).map_err(|error| {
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
    let contribution = quantity_metadata(column, currency.as_deref(), effect.amount)?;
    let target = ResolvedTarget {
        table_definition_id,
        table_name,
        row_id,
        physical_column,
        contribution,
    };
    Ok(target)
}

async fn resolve_stored_target(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    physical_column: String,
    contribution: Contribution,
) -> Result<ResolvedTarget, Status> {
    let table_name =
        crate::catalog::repo::tables::name_by_id(&mut **tx, table_definition_id)
            .await
            .and_then(crate::catalog::repo::required)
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
        contribution,
    })
}

fn quantity_metadata(
    column: &ColumnDeclaration,
    column_currency: Option<&str>,
    effect_amount: ScriptLedgerAmount,
) -> Result<Contribution, Status> {
    let field_type = &column.field_type;
    if field_type.is_integer() {
        let ScriptLedgerAmount::Quantity(amount) = effect_amount else {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-d38fc7bae3cc",
            ));
        };
        return Ok(Contribution::Quantity {
            kind: QuantityKind::Integer,
            unit: "unit".to_string(),
            amount,
        });
    }
    if *field_type == FieldType::Numeric {
        let ScriptLedgerAmount::Quantity(amount) = effect_amount else {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-88550ac7f859",
            ));
        };
        return Ok(Contribution::Quantity {
            kind: QuantityKind::Decimal,
            unit: "unit".to_string(),
            amount,
        });
    }
    if field_type.is_money() {
        let currency = column_currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-1fe38155b1a7")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::failed_precondition)?;
        return match effect_amount {
            ScriptLedgerAmount::Money(money) if money.currency().iso_alpha_code == currency => {
                let rounding = common::money::MoneyRounding::try_from(column.rounding)
                    .map_err(crate::error::internal)?;
                if rounding == common::money::MoneyRounding::HalfUp && !money.is_zero() {
                    super::model::validate_money(money.abs())?;
                }
                Ok(Contribution::Money(money))
            }
            _ => Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3be1318feacb",
                &[("v0", format!("{}", currency))],
            )),
        };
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
) -> Result<Decimal, Status> {
    let sql = format!(
        "SELECT deleted, {}::numeric FROM {}.{} WHERE id = $1 FOR NO KEY UPDATE",
        quote_identifier(&target.physical_column),
        quote_identifier(profile_name),
        quote_identifier(&target.table_name)
    );
    let (deleted, held) = sqlx::query_as::<_, (bool, StoredDecimal)>(sqlx::AssertSqlSafe(sql))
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
    Ok(held.0)
}

async fn post_delta(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTarget,
    delta: Contribution,
    corrects_entry_id: Option<i64>,
    source: &LedgerSource,
) -> Result<(i64, Decimal), Status> {
    let name = super::column_ledger_name(
        target.table_definition_id, target.row_id, &target.physical_column,
    );
    Ok(match delta {
        Contribution::Money(amount) => {
            let entry = post_column_money_entry(
                tx,
                MoneyEntry {
                    corrects_entry_id,
                    source: Some(source.clone()),
                    profile_name: profile_name.to_string(),
                    name,
                    change: MoneyChange::from_signed(amount),
                },
            )
            .await?;
            (entry.id, *entry.balance.amount())
        }
        Contribution::Quantity { kind, unit, amount } => {
            let entry = post_quantity_entry_in_transaction(
                tx,
                QuantityEntry {
                    corrects_entry_id,
                    source: Some(source.clone()),
                    profile_name: profile_name.to_string(),
                    name,
                    kind,
                    unit,
                    change: QuantityChange::from_signed(amount),
                },
            )
            .await?;
            (entry.id, entry.balance)
        }
    })
}

async fn apply_delta(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    target: &ResolvedTarget,
    delta: Contribution,
    corrects_entry_id: Option<i64>,
    source: &LedgerSource,
    touched: &mut TouchedTargets,
) -> Result<Option<i64>, Status> {
    if delta.is_zero() {
        return Ok(None);
    }
    let held = lock_target_row(tx, profile_name, target).await?;
    crate::tables_data::row_locks::guard_ledger_projection(
        tx,
        target.table_definition_id,
        target.row_id,
        std::slice::from_ref(&target.physical_column),
    )
    .await?;
    touched.rows.insert((target.table_definition_id, target.row_id));
    let (entry_id, balance) = post_delta(tx, profile_name, target, delta, corrects_entry_id, source).await?;
    let sql = format!(
        "UPDATE {}.{} SET {} = $1 WHERE id = $2",
        quote_identifier(profile_name),
        quote_identifier(&target.table_name),
        quote_identifier(&target.physical_column)
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(balance)
        .bind(target.row_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::tables_data::row_locks::immutability_status(&error).unwrap_or_else(|| {
                crate::error::internal(format!(
                    "Failed to project quantity ledger balance: {error}"
                ))
            })
        })?;
    if held != balance {
        let cell = |value: Decimal| -> Result<Cell, Status> {
            Ok(match &target.contribution {
                Contribution::Money(amount) => Cell::Money(IsoMoney::from_decimal(value, amount.currency())),
                Contribution::Quantity { kind: QuantityKind::Integer, .. } => {
                    Cell::Integer(i64::try_from(value).map_err(crate::error::internal)?)
                }
                Contribution::Quantity { .. } => Cell::Decimal(value),
            })
        };
        touched.changes.push((
            (target.table_definition_id, target.row_id), target.physical_column.clone(),
            cell(held)?, cell(balance)?,
        ));
    }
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
    Ok(Some(entry_id))
}

fn same_target(previous: &StoredContribution, target: &ResolvedTarget) -> bool {
    previous.target_table_definition_id == target.table_definition_id
        && previous.target_row_id == target.row_id
        && previous.target_physical_column == target.physical_column
        && previous.signed_amount.quantity_type() == target.contribution.quantity_type()
        && previous.signed_amount.unit() == target.contribution.unit()
}

struct StoredContributionRow {
    script_id: Option<i64>,
    effect_index: i32,
    target_table_definition_id: i64,
    target_row_id: i64,
    target_physical_column: String,
    quantity_type: i16,
    unit: String,
    signed_amount: StoredDecimal,
    entry_id: Option<i64>,
}

fn stored_contribution_from_row(row: StoredContributionRow) -> Result<StoredContribution, Status> {
    let quantity_type = QuantityType::from_code(row.quantity_type)?;
    let unit = row.unit;
    let signed_amount = match quantity_type.kind() {
        None => Contribution::Money(
            crate::column_types::money::money_from_decimal(row.signed_amount.0, &unit)
                .map_err(crate::error::internal)?,
        ),
        Some(kind) => Contribution::Quantity {
            kind,
            unit,
            amount: row.signed_amount.0,
        },
    };
    Ok(StoredContribution {
        entry_id: row.entry_id,
        effect_index: row.effect_index,
        target_table_definition_id: row.target_table_definition_id,
        target_row_id: row.target_row_id,
        target_physical_column: row.target_physical_column,
        signed_amount,
    })
}

#[cfg(test)]
#[path = "contribution_tests.rs"]
mod tests;
