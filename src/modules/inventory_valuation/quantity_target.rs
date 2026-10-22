use common::field_type::FieldType;
use crate::table_definition::models::ColumnDeclaration;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::table_source;
use crate::column_types::stored_decimal;
use crate::quantity_ledger::{QuantityLedgerEntry, QuantityKind, ledger};

use super::calculation::Operation;
use super::model::{Location, OpeningMode, RecordIdentity};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct ColumnTarget {
    pub row: RecordIdentity,
    pub column_id: i64,
}

pub(super) enum TargetSpec {
    Ledger {
        name: String,
        quantity_type: QuantityKind,
    },
    Column(ColumnTarget),
}

pub(super) struct Adoption {
    pub pool_id: i64,
    pub location: Location,
    pub target: TargetSpec,
    pub mode: OpeningMode,
    pub expected_quantity: Decimal,
}

#[derive(Debug)]
pub(super) struct Projection {
    pub identity: ColumnTarget,
    physical: String,
    pub quantity_type: QuantityKind,
}

#[derive(Debug)]
pub(super) struct Target {
    pub id: i64,
    pub location: Location,
    pub ledger_name: String,
    pub quantity_type: QuantityKind,
    pub unit: String,
    pub adopted: Decimal,
    pub mode: OpeningMode,
    pub adoption_calculation_id: Option<i64>,
    pub projection: Option<Projection>,
}

impl Projection {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        identity: ColumnTarget,
    ) -> Result<Self, Status> {
        let source = table_source::load(&mut **tx, identity.row.table_id).await?;
        if source.schema_id != schema_id || identity.row.row_id <= 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ec1a118a06be",
            ));
        }
        let row = sqlx::query(
            "SELECT column_meta.physical_name, column_meta.display_name, column_meta.field_type, definition.columns
             FROM table_definition_columns column_meta JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
             WHERE column_meta.id = $1 AND definition.id = $2 AND definition.deleted = FALSE",
        ).bind(identity.column_id).bind(identity.row.table_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-87ca3cf0ca3a"))?;
        let columns = serde_json::from_value::<Vec<common::proto::komp_ac::table_definition::ColumnDefinition>>(
            row.try_get("columns").map_err(crate::error::internal)?,
        )
        .map_err(crate::error::internal)?
        .into_iter()
        .map(ColumnDeclaration::from_request)
        .collect::<Result<Vec<_>, _>>()?;
        let alias: String = row
            .try_get("display_name")
            .map_err(crate::error::internal)?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type").map_err(crate::error::internal)?;
        let column = columns
            .iter()
            .find(|column| column.name == alias)
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-b8759ad5dabc"))?;
        if !column.quantity_ledger || column.field_type != field_type {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-45ce0eb211d8",
            ));
        }
        let quantity_type = match field_type {
            FieldType::Int | FieldType::BigInt => QuantityKind::Integer,
            FieldType::Numeric => QuantityKind::Decimal,
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-4e87502136c5",
                ));
            }
        };
        Ok(Self {
            identity,
            physical: row
                .try_get("physical_name")
                .map_err(crate::error::internal)?,
            quantity_type,
        })
    }

    pub fn ledger_name(&self) -> String {
        format!(
            "column:{}:{}:{}",
            self.identity.row.table_id, self.identity.row.row_id, self.physical
        )
    }

    pub async fn lock(&self, tx: &mut Transaction<'_, Postgres>) -> Result<Decimal, Status> {
        crate::quantity_ledger::read_column_quantity(
            &mut **tx,
            self.identity.row.table_id,
            self.identity.row.row_id,
            &self.physical,
        )
        .await
    }
}

pub(super) fn check_balance(
    entry: Option<&QuantityLedgerEntry>,
    quantity_type: QuantityKind,
    unit: &str,
    expected: Decimal,
) -> Result<(), Status> {
    if expected < Decimal::ZERO
        || (quantity_type == QuantityKind::Integer && !expected.fract().is_zero())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a4328e4decda",
        ));
    }
    if let Some(entry) = entry {
        if entry.kind != quantity_type || entry.unit != unit {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-1da32d7ea429",
            ));
        }
        if entry.balance != expected {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-731e0aea203c",
            ));
        }
    } else if !expected.is_zero() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-88c4a27c6532",
        ));
    }
    Ok(())
}

pub(super) async fn adopt(
    tx: &mut Transaction<'_, Postgres>,
    operation: Operation,
    adoption: Adoption,
) -> Result<i64, Status> {
    super::configuration::lock(tx, operation.schema_id).await?;
    let row = sqlx::query(
        "SELECT pool.base_unit, profile.name AS profile_name FROM inventory_pools pool JOIN schemas profile ON profile.id = pool.schema_id
         WHERE pool.schema_id = $1 AND pool.id = $2
           AND EXISTS (SELECT 1 FROM inventory_operations operation WHERE operation.schema_id = $1 AND operation.id = $3 AND operation.actor_id = $4)
         FOR UPDATE OF pool",
    ).bind(operation.schema_id).bind(adoption.pool_id).bind(operation.id).bind(operation.actor_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-50b6196f6b11"))?;
    let profile: String = row
        .try_get("profile_name")
        .map_err(crate::error::internal)?;
    let unit: String = row.try_get("base_unit").map_err(crate::error::internal)?;
    if unit.is_empty() || unit.trim() != unit || unit.chars().count() > 32 {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-17ae967657b6",
        ));
    }
    let (ledger_name, quantity_type, projection) = match adoption.target {
        TargetSpec::Ledger {
            name,
            quantity_type,
        } => {
            if name.starts_with("column:") {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-6d32509e3252",
                ));
            }
            (name, quantity_type, None)
        }
        TargetSpec::Column(identity) => {
            let projection = Projection::load(tx, operation.schema_id, identity).await?;
            (
                projection.ledger_name(),
                projection.quantity_type,
                Some(projection),
            )
        }
    };
    let unit = if projection.is_some() {
        "unit".to_owned()
    } else {
        unit
    };
    if ledger_name.is_empty()
        || ledger_name.trim() != ledger_name
        || ledger_name.chars().count() > 128
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d075af107420",
        ));
    }
    if adoption.mode == OpeningMode::CreateQuantity && !adoption.expected_quantity.is_zero() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4d455804de5c",
        ));
    }
    match adoption.location {
        Location::Unlocated => {}
        Location::Site(identity) => {
            let source = table_source::load(&mut **tx, identity.table_id).await?;
            if source.schema_id != operation.schema_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-d9f90ff94223",
                ));
            }
            if crate::tables_data::read_source_record(
                &mut **tx,
                identity.table_id,
                identity.row_id,
                &[],
            )
            .await?
            .deleted
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-6c136304ea2c",
                ));
            }
        }
        Location::InTransit(event) => {
            if event.0 <= 0 || adoption.mode != OpeningMode::CreateQuantity || projection.is_some()
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-326533d0ddcc",
                ));
            }
        }
    }
    let location_key = serde_json::to_string(&adoption.location).map_err(crate::error::internal)?;
    let existing = sqlx::query(
        "SELECT id, pool_id, location_key, adoption_operation_id FROM inventory_quantity_targets
         WHERE schema_id = $1 AND (ledger_name = $2 OR (pool_id = $3 AND location_key = $4))",
    )
    .bind(operation.schema_id)
    .bind(&ledger_name)
    .bind(adoption.pool_id)
    .bind(&location_key)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if let Some(existing) = existing {
        if existing
            .try_get::<i64, _>("pool_id")
            .map_err(crate::error::internal)?
            == adoption.pool_id
            && existing
                .try_get::<String, _>("location_key")
                .map_err(crate::error::internal)?
                == location_key
            && existing
                .try_get::<i64, _>("adoption_operation_id")
                .map_err(crate::error::internal)?
                == operation.id
        {
            let id: i64 = existing.try_get("id").map_err(crate::error::internal)?;
            let targets = load(tx, operation.schema_id, adoption.pool_id).await?;
            let target = targets
                .iter()
                .find(|target| target.id == id)
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-59134b5d9fe0"))?;
            if target.ledger_name == ledger_name
                && target.quantity_type == quantity_type
                && target.mode == adoption.mode
                && target.adopted == adoption.expected_quantity
                && target.projection.as_ref().map(|column| column.identity)
                    == projection.as_ref().map(|column| column.identity)
            {
                return Ok(id);
            }
        }
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-39ae9c80b164",
        ));
    }
    if let Some(projection) = &projection {
        if projection.lock(tx).await? != adoption.expected_quantity {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-3b211facf0a4",
            ));
        }
    }
    let current = ledger::read_current_quantity_in_transaction(tx, &profile, &ledger_name).await?;
    check_balance(
        current.as_ref(),
        quantity_type,
        &unit,
        adoption.expected_quantity,
    )?;
    let mode = match adoption.mode {
        OpeningMode::CreateQuantity => "create_quantity",
        OpeningMode::AttachExistingQuantity => "attach_existing_quantity",
    };
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO inventory_quantity_targets (schema_id, pool_id, location_key, target_table_id, target_row_id, target_column_id,
             ledger_name, quantity_type, unit, adopted_quantity, opening_mode, adoption_operation_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING id",
    ).bind(operation.schema_id).bind(adoption.pool_id).bind(location_key)
        .bind(projection.as_ref().map(|column| column.identity.row.table_id)).bind(projection.as_ref().map(|column| column.identity.row.row_id))
        .bind(projection.as_ref().map(|column| column.identity.column_id)).bind(&ledger_name).bind(quantity_type.code()).bind(unit)
        .bind(adoption.expected_quantity).bind(mode).bind(operation.id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(id)
}

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    pool_id: i64,
) -> Result<Vec<Target>, Status> {
    let rows = sqlx::query(
        "SELECT target.id, target.location_key, target.target_table_id, target.target_row_id, target.target_column_id,
                target.ledger_name, target.quantity_type, target.unit, target.adopted_quantity, target.opening_mode,
                target.adoption_calculation_id
         FROM inventory_quantity_targets target
         WHERE target.schema_id = $1 AND target.pool_id = $2 ORDER BY target.id",
    ).bind(schema_id).bind(pool_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut targets = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let ids: (Option<i64>, Option<i64>, Option<i64>) = (
            row.try_get("target_table_id")
                .map_err(crate::error::internal)?,
            row.try_get("target_row_id")
                .map_err(crate::error::internal)?,
            row.try_get("target_column_id")
                .map_err(crate::error::internal)?,
        );
        let projection = match ids {
            (None, None, None) => None,
            (Some(table_id), Some(row_id), Some(column_id)) => Some(
                Projection::load(
                    tx,
                    schema_id,
                    ColumnTarget {
                        row: RecordIdentity { table_id, row_id },
                        column_id,
                    },
                )
                .await?,
            ),
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::DataLoss,
                    "server-a46920323653",
                ));
            }
        };
        let quantity_type = QuantityKind::from_code(
            row.try_get("quantity_type")
                .map_err(crate::error::internal)?,
        )?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-712d73b565f3")
        })?;
        let ledger_name: String = row.try_get("ledger_name").map_err(crate::error::internal)?;
        if projection.as_ref().is_some_and(|column| {
            column.quantity_type != quantity_type || column.ledger_name() != ledger_name
        })
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-712d73b565f3",
            ));
        }
        let mode = match row
            .try_get::<String, _>("opening_mode")
            .map_err(crate::error::internal)?
            .as_str()
        {
            "create_quantity" => OpeningMode::CreateQuantity,
            "attach_existing_quantity" => OpeningMode::AttachExistingQuantity,
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::DataLoss,
                    "server-ca1f7b1803da",
                ));
            }
        };
        targets.push(Target {
            id: row.try_get("id").map_err(crate::error::internal)?,
            location: serde_json::from_str(
                &row.try_get::<String, _>("location_key")
                    .map_err(crate::error::internal)?,
            )
            .map_err(crate::error::internal)?,
            ledger_name,
            quantity_type,
            unit: row.try_get("unit").map_err(crate::error::internal)?,
            adopted: stored_decimal::read(&row, "adopted_quantity")
                .map_err(crate::error::internal)?,
            mode,
            adoption_calculation_id: row
                .try_get("adoption_calculation_id")
                .map_err(crate::error::internal)?,
            projection,
        });
    }
    Ok(targets)
}
