use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use std::collections::HashMap;

use common::proto::komp_ac::table_definition::ColumnDefinition;
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::column_types::money::IsoMoney;
use crate::script_support::link_resolution::LinkResolver;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::steel::builtins::functions::{
    QuantityLedgerEffect, QuantityLedgerOperation, ScriptLedgerAmount,
};

use super::ledger::{post_money_entry_in_transaction, post_quantity_entry_in_transaction};
use super::model::QuantityType;
use super::{MoneyChange, MoneyEntry, QuantityChange, QuantityEntry, QuantityKind};

#[derive(Clone, Debug)]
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

    fn subtract(&self, other: &Self) -> Result<Self, Status> {
        match (self, other) {
            (Self::Money(left), Self::Money(right)) => {
                left.sub(*right).map(Self::Money).map_err(crate::error::money)
            }
            (
                Self::Quantity {
                    kind,
                    unit,
                    amount: left,
                },
                Self::Quantity {
                    kind: other_kind,
                    unit: other_unit,
                    amount: right,
                },
            ) if kind == other_kind && unit == other_unit => {
                let amount = super::ledger::exact_quantity_add(*left, -*right).ok_or_else(|| {
                    crate::i18n::status(tonic::Code::OutOfRange, "server-75167732b564")
                })?;
                Ok(Self::Quantity {
                    kind: *kind,
                    unit: unit.clone(),
                    amount,
                })
            }
            _ => Err(Status::invalid_argument("Quantity contribution type or unit mismatch")),
        }
    }
}

#[derive(Debug)]
struct StoredContribution {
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
            QuantityLedgerOperation::Add => target.contribution.clone(),
            QuantityLedgerOperation::Subtract => target.contribution.negate(),
        };

        if let Some(previous) = existing.remove(&effect_index) {
            if same_target(&previous, &target) {
                let delta = signed_amount.subtract(&previous.signed_amount)?;
                apply_delta(tx, profile_name, &target, delta).await?;
            } else {
                let previous_target = resolve_stored_target(
                    tx,
                    previous.target_table_definition_id,
                    previous.target_row_id,
                    previous.target_physical_column.clone(),
                    previous.signed_amount.clone(),
                )
                .await?;
                apply_delta(
                    tx,
                    profile_name,
                    &previous_target,
                    previous.signed_amount.negate(),
                )
                .await?;
                apply_delta(tx, profile_name, &target, signed_amount.clone()).await?;
            }
        } else {
            apply_delta(tx, profile_name, &target, signed_amount.clone()).await?;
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
        .bind(signed_amount.quantity_type().code())
        .bind(signed_amount.unit())
        .bind(signed_amount.storage_amount())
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
            previous.signed_amount.clone(),
        )
        .await?;
        apply_delta(
            tx,
            profile_name,
            &previous_target,
            previous.signed_amount.negate(),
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
            contribution.signed_amount.clone(),
        )
        .await?;
        apply_delta(
            tx,
            profile_name,
            &target,
            contribution.signed_amount.negate(),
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
        contribution,
    })
}

fn quantity_metadata(
    column: &ColumnDefinition,
    column_currency: Option<&str>,
    effect_amount: ScriptLedgerAmount,
) -> Result<Contribution, Status> {
    let field_type = column.field_type.to_ascii_lowercase();
    if matches!(field_type.as_str(), "int" | "bigint") {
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
    if field_type == "numeric" {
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
    if field_type == "money" {
        let currency = column_currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-1fe38155b1a7")
        })?;
        crate::column_types::money::require_iso_currency_code(currency)
            .map_err(Status::failed_precondition)?;
        return match effect_amount {
            ScriptLedgerAmount::Money(money) if money.currency().iso_alpha_code == currency => {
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
    delta: Contribution,
) -> Result<(), Status> {
    if delta.is_zero() {
        return Ok(());
    }
    lock_target_row(tx, profile_name, target).await?;
    let name = format!(
        "column:{}:{}:{}",
        target.table_definition_id, target.row_id, target.physical_column
    );
    let balance = match delta {
        Contribution::Money(amount) => {
            let change = if amount.is_positive() {
                MoneyChange::Add(amount)
            } else {
                MoneyChange::Subtract(-amount)
            };
            let entry = post_money_entry_in_transaction(
                tx,
                MoneyEntry {
                    profile_name: profile_name.to_string(),
                    name,
                    change,
                },
            )
            .await?;
            *entry.balance.amount()
        }
        Contribution::Quantity { kind, unit, amount } => {
            let change = if amount > Decimal::ZERO {
                QuantityChange::Add(amount)
            } else {
                QuantityChange::Subtract(-amount)
            };
            post_quantity_entry_in_transaction(
                tx,
                QuantityEntry {
                    profile_name: profile_name.to_string(),
                    name,
                    kind,
                    unit,
                    change,
                },
            )
            .await?
            .balance
        }
    };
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
        && previous.signed_amount.quantity_type() == target.contribution.quantity_type()
        && previous.signed_amount.unit() == target.contribution.unit()
}

fn stored_contribution_from_row(row: sqlx::postgres::PgRow) -> Result<StoredContribution, Status> {
    let quantity_type =
        QuantityType::from_code(row.try_get("quantity_type").map_err(internal_row_error)?)?;
    let unit: String = row.try_get("unit").map_err(internal_row_error)?;
    let signed_amount = match quantity_type.kind() {
        None => Contribution::Money(
            crate::column_types::stored_money::read_money(&row, "signed_amount", &unit)?,
        ),
        Some(kind) => Contribution::Quantity {
            kind,
            unit,
            amount: crate::column_types::stored_decimal::read(&row, "signed_amount")
                .map_err(internal_row_error)?,
        },
    };
    Ok(StoredContribution {
        effect_index: row.try_get("effect_index").map_err(internal_row_error)?,
        target_table_definition_id: row
            .try_get("target_table_definition_id")
            .map_err(internal_row_error)?,
        target_row_id: row.try_get("target_row_id").map_err(internal_row_error)?,
        target_physical_column: row
            .try_get("target_physical_column")
            .map_err(internal_row_error)?,
        signed_amount,
    })
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!(
        "Failed to read quantity ledger contribution: {error}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::money::money_from_decimal;
    use rust_decimal_macros::dec;

    fn column(field_type: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: "stock".to_string(),
            field_type: field_type.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn script_boundary_selects_one_typed_ledger() {
        let money = money_from_decimal(dec!(2.50), "EUR").unwrap();
        for field_type in ["int", "bigint", "numeric"] {
            assert!(
                quantity_metadata(
                    &column(field_type),
                    None,
                    ScriptLedgerAmount::Money(money),
                )
                .is_err()
            );
            let contribution = quantity_metadata(
                &column(field_type),
                None,
                ScriptLedgerAmount::Quantity(dec!(2)),
            )
            .unwrap();
            assert!(matches!(
                contribution,
                Contribution::Quantity { amount, .. } if amount == dec!(2)
            ));
        }
        let contribution = quantity_metadata(
            &column("money"),
            Some("EUR"),
            ScriptLedgerAmount::Money(money),
        )
        .unwrap();
        assert!(matches!(contribution, Contribution::Money(value) if value == money));
        for currency in [None, Some("USD"), Some("kg")] {
            assert!(
                quantity_metadata(
                    &column("money"),
                    currency,
                    ScriptLedgerAmount::Money(money),
                )
                .is_err()
            );
        }
        assert!(
            quantity_metadata(
                &column("money"),
                Some("EUR"),
                ScriptLedgerAmount::Quantity(dec!(2)),
            )
            .is_err()
        );
    }

    #[test]
    fn contribution_deltas_keep_typed_arithmetic() {
        let money = money_from_decimal(dec!(2.50), "EUR").unwrap();
        let contribution = Contribution::Money(money);
        assert!(matches!(contribution.negate(), Contribution::Money(value) if value == -money));
        assert!(contribution.subtract(&contribution).unwrap().is_zero());
        let quantity = Contribution::Quantity {
            kind: QuantityKind::Decimal,
            unit: "unit".to_string(),
            amount: dec!(2.50),
        };
        assert!(quantity.subtract(&quantity).unwrap().is_zero());
        assert!(quantity.subtract(&contribution).is_err());
        let other_currency = Contribution::Money(money_from_decimal(dec!(2.50), "USD").unwrap());
        assert!(contribution.subtract(&other_currency).is_err());
        let large = Contribution::Quantity {
            kind: QuantityKind::Decimal,
            unit: "unit".to_string(),
            amount: dec!(792281625142643375935439503.35),
        };
        let small = Contribution::Quantity {
            kind: QuantityKind::Decimal,
            unit: "unit".to_string(),
            amount: dec!(-0.01),
        };
        assert!(large.subtract(&small).is_err());
    }
}
