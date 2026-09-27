use common::proto::komp_ac::table_definition::ColumnDefinition;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::table_source::{self, TableSource, quote};
use crate::column_types::stored_decimal;
use crate::quantity_ledger::{QuantityLedgerEntry, QuantityOwner, QuantityType, ledger};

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
        quantity_type: QuantityType,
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
    source: TableSource,
    physical: String,
    pub quantity_type: QuantityType,
}

#[derive(Debug)]
pub(super) struct Target {
    pub id: i64,
    pub location: Location,
    pub ledger_name: String,
    pub quantity_type: QuantityType,
    pub unit: String,
    pub adopted: Decimal,
    pub mode: OpeningMode,
    pub adoption_calculation_id: Option<i64>,
    pub projection: Option<Projection>,
}

fn conflict() -> Status {
    Status::failed_precondition(
        "This stock target is managed by inventory valuation; use its configured posting or correction operation and remove the independent quantity script effect",
    )
}

pub(crate) async fn require_unmanaged_stream(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    name: &str,
) -> Result<(), Status> {
    let managed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM quantity_ledger_owners owner JOIN schemas profile ON profile.id = owner.schema_id
         WHERE profile.name = $1 AND owner.name = $2)",
    ).bind(profile).bind(name).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if managed {
        return Err(conflict());
    }
    Ok(())
}

impl Projection {
    pub async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        identity: ColumnTarget,
    ) -> Result<Self, Status> {
        let source = table_source::load(&mut **tx, identity.row.table_id).await?;
        if source.schema_id != schema_id || identity.row.row_id <= 0 {
            return Err(Status::invalid_argument(
                "Inventory quantity targets must be valid rows in this profile",
            ));
        }
        let row = sqlx::query(
            "SELECT column_meta.physical_name, column_meta.display_name, column_meta.field_type, definition.columns
             FROM table_definition_columns column_meta JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
             WHERE column_meta.id = $1 AND definition.id = $2 AND definition.deleted = FALSE",
        ).bind(identity.column_id).bind(identity.row.table_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::invalid_argument("Inventory quantity column does not belong to the target table"))?;
        let columns: Vec<ColumnDefinition> =
            serde_json::from_value(row.try_get("columns").map_err(crate::error::internal)?)
                .map_err(crate::error::internal)?;
        let alias: String = row
            .try_get("display_name")
            .map_err(crate::error::internal)?;
        let field_type: String = row.try_get("field_type").map_err(crate::error::internal)?;
        let column = columns
            .iter()
            .find(|column| column.name == alias)
            .ok_or_else(|| {
                Status::data_loss("Inventory quantity column has no matching catalog definition")
            })?;
        if !column.quantity_ledger || !column.field_type.eq_ignore_ascii_case(&field_type) {
            return Err(Status::invalid_argument(
                "Inventory quantity projection requires a consistent quantity-ledger column",
            ));
        }
        let quantity_type = match field_type.to_ascii_lowercase().as_str() {
            "int" | "bigint" => QuantityType::Integer,
            "numeric" => QuantityType::Decimal,
            _ => {
                return Err(Status::invalid_argument(
                    "Inventory stock cannot use a money or non-numeric quantity target",
                ));
            }
        };
        Ok(Self {
            identity,
            source,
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
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT deleted, version, {}::NUMERIC AS quantity FROM {} WHERE id = $1 AND {} FOR NO KEY UPDATE",
            quote(&self.physical), self.source.physical_relation(), self.source.scope_predicate()
        ))).bind(self.identity.row.row_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::failed_precondition("Inventory quantity target row no longer exists"))?;
        if row
            .try_get::<bool, _>("deleted")
            .map_err(crate::error::internal)?
        {
            return Err(Status::failed_precondition(
                "Inventory quantity target row is deleted",
            ));
        }
        crate::tables_data::operations::row_versioning::require_archive_for_linked_table(
            tx,
            self.identity.row.table_id,
            self.identity.row.row_id,
            row.try_get("version").map_err(crate::error::internal)?,
        )
        .await?;
        stored_decimal::read(&row, "quantity").map_err(crate::error::internal)
    }

    pub async fn project(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        quantity: Decimal,
    ) -> Result<(), Status> {
        let affected = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {} SET {} = $1 WHERE id = $2 AND {} AND deleted = FALSE",
            self.source.physical_relation(),
            quote(&self.physical),
            self.source.scope_predicate()
        )))
        .bind(quantity)
        .bind(self.identity.row.row_id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .rows_affected();
        if affected != 1 {
            return Err(Status::aborted(
                "Inventory quantity target changed during posting",
            ));
        }
        crate::search::enqueue_search_index_job(
            tx,
            &self.source.schema,
            &self.source.relation,
            self.identity.row.row_id,
            crate::search::SearchIndexOperation::Upsert,
        )
        .await
        .map_err(crate::error::internal)?;
        Ok(())
    }
}

pub(super) fn check_balance(
    entry: Option<&QuantityLedgerEntry>,
    quantity_type: QuantityType,
    unit: &str,
    expected: Decimal,
) -> Result<(), Status> {
    if quantity_type == QuantityType::Money
        || expected < Decimal::ZERO
        || (quantity_type == QuantityType::Integer && !expected.fract().is_zero())
    {
        return Err(Status::invalid_argument(
            "Inventory stock requires a nonnegative quantity matching its integer or decimal target",
        ));
    }
    if let Some(entry) = entry {
        if entry.quantity_type != quantity_type || entry.unit != unit {
            return Err(Status::failed_precondition(
                "Existing stock ledger type or unit differs from the configured base unit; resolve the unit mapping before adoption",
            ));
        }
        if entry.balance != expected {
            return Err(Status::failed_precondition(
                "Stock ledger and inventory quantities differ; reconcile them before posting",
            ));
        }
    } else if !expected.is_zero() {
        return Err(Status::failed_precondition(
            "Existing stock quantity has no matching quantity-ledger balance",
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
        .ok_or_else(|| Status::not_found("Inventory pool or adoption operation not found for this actor and profile"))?;
    let profile: String = row
        .try_get("profile_name")
        .map_err(crate::error::internal)?;
    let unit: String = row.try_get("base_unit").map_err(crate::error::internal)?;
    if unit.is_empty() || unit.trim() != unit || unit.chars().count() > 32 {
        return Err(Status::data_loss("Inventory pool has an invalid base unit"));
    }
    let (ledger_name, quantity_type, projection) = match adoption.target {
        TargetSpec::Ledger {
            name,
            quantity_type,
        } => {
            if name.starts_with("column:") {
                return Err(Status::invalid_argument(
                    "Column-backed ledgers must be adopted through their catalog column identity",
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
    if ledger_name.is_empty()
        || ledger_name.trim() != ledger_name
        || ledger_name.chars().count() > 128
    {
        return Err(Status::invalid_argument(
            "Inventory ledger name must contain 1 to 128 characters without surrounding whitespace",
        ));
    }
    if adoption.mode == OpeningMode::CreateQuantity && !adoption.expected_quantity.is_zero() {
        return Err(Status::invalid_argument(
            "Create-quantity adoption requires an empty stock target; use attach-existing for recorded units",
        ));
    }
    match adoption.location {
        Location::Unlocated => {}
        Location::Site(identity) => {
            let source = table_source::load(&mut **tx, identity.table_id).await?;
            if source.schema_id != operation.schema_id {
                return Err(Status::invalid_argument(
                    "Stock location must belong to this profile",
                ));
            }
            let exists: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE id = $1 AND {} AND deleted = FALSE FOR SHARE NOWAIT",
                source.physical_relation(), source.scope_predicate()
            )))
            .bind(identity.row_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(super::operations::lock_error)?;
            if exists.is_none() {
                return Err(Status::invalid_argument(
                    "Stock location row does not exist",
                ));
            }
        }
        Location::InTransit(event) => {
            if event.0 <= 0 || adoption.mode != OpeningMode::CreateQuantity || projection.is_some()
            {
                return Err(Status::invalid_argument(
                    "In-transit stock requires an empty dedicated ledger for its dispatch",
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
                .ok_or_else(|| Status::data_loss("Adopted inventory target is missing"))?;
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
        return Err(Status::already_exists(
            "Inventory location or quantity target has already been adopted with different inputs",
        ));
    }
    if let Some(projection) = &projection {
        if projection.lock(tx).await? != adoption.expected_quantity {
            return Err(Status::failed_precondition(
                "Quantity column differs from the accepted adoption quantity",
            ));
        }
    }
    let current = ledger::lock_current_quantity_in_transaction(tx, &profile, &ledger_name).await?;
    check_balance(
        current.as_ref(),
        quantity_type,
        &unit,
        adoption.expected_quantity,
    )?;
    require_unmanaged_stream(tx, &profile, &ledger_name).await?;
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
    sqlx::query("INSERT INTO quantity_ledger_owners (schema_id, name, owner_kind, owner_id) VALUES ($1, $2, $3, $4)")
        .bind(operation.schema_id).bind(ledger_name).bind(QuantityOwner::InventoryValuation.code()).bind(id)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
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
                target.adoption_calculation_id, owner.owner_kind, owner.owner_id
         FROM inventory_quantity_targets target LEFT JOIN quantity_ledger_owners owner ON owner.schema_id = target.schema_id AND owner.name = target.ledger_name
         WHERE target.schema_id = $1 AND target.pool_id = $2 ORDER BY target.id",
    ).bind(schema_id).bind(pool_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut targets = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let owner_kind: Option<i16> = row.try_get("owner_kind").map_err(crate::error::internal)?;
        let owner_id: Option<i64> = row.try_get("owner_id").map_err(crate::error::internal)?;
        if owner_kind.map(QuantityOwner::from_code).transpose()?
            != Some(QuantityOwner::InventoryValuation)
            || owner_id != Some(id)
        {
            return Err(Status::data_loss(
                "Inventory quantity target is missing its matching ledger ownership",
            ));
        }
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
                return Err(Status::data_loss(
                    "Inventory quantity target has incomplete column identity",
                ));
            }
        };
        let quantity_type = QuantityType::from_code(
            row.try_get("quantity_type")
                .map_err(crate::error::internal)?,
        )?;
        let ledger_name: String = row.try_get("ledger_name").map_err(crate::error::internal)?;
        if quantity_type == QuantityType::Money
            || projection.as_ref().is_some_and(|column| {
                column.quantity_type != quantity_type || column.ledger_name() != ledger_name
            })
        {
            return Err(Status::failed_precondition(
                "Inventory quantity target type or physical identity changed",
            ));
        }
        let mode = match row
            .try_get::<String, _>("opening_mode")
            .map_err(crate::error::internal)?
            .as_str()
        {
            "create_quantity" => OpeningMode::CreateQuantity,
            "attach_existing_quantity" => OpeningMode::AttachExistingQuantity,
            _ => return Err(Status::data_loss("Invalid inventory opening-quantity mode")),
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

pub(super) async fn guard_row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let Some(row_id) = context.record_id else {
        return Ok(());
    };
    if context.mutation == RowMutation::Delete {
        let key = serde_json::to_string(&Location::Site(RecordIdentity { table_id: context.table.table_definition_id, row_id })).map_err(crate::error::internal)?;
        let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_quantity_targets WHERE schema_id = $1 AND location_key = $2)")
            .bind(context.table.schema_id).bind(key).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used { return Err(Status::failed_precondition("This stock location is retained by inventory setup or history and cannot be deleted")); }
    }
    let columns: Vec<i64> = sqlx::query_scalar(
        "SELECT target_column_id FROM inventory_quantity_targets WHERE schema_id = $1 AND target_table_id = $2 AND target_row_id = $3 ORDER BY target_column_id",
    ).bind(context.table.schema_id).bind(context.table.table_definition_id).bind(row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if !columns.is_empty() && context.mutation == RowMutation::Delete {
        return Err(Status::failed_precondition(
            "A managed inventory quantity target cannot be deleted; resolve its retained stock history first",
        ));
    }
    if phase != RowPhase::AfterWrite {
        return Ok(());
    }
    for column_id in columns {
        let projection = Projection::load(
            tx,
            context.table.schema_id,
            ColumnTarget {
                row: RecordIdentity {
                    table_id: context.table.table_definition_id,
                    row_id,
                },
                column_id,
            },
        )
        .await?;
        let projected = projection.lock(tx).await?;
        let current = ledger::lock_current_quantity_in_transaction(
            tx,
            context.table.profile_name,
            &projection.ledger_name(),
        )
        .await?;
        if current
            .as_ref()
            .map_or(Decimal::ZERO, |entry| entry.balance)
            != projected
        {
            return Err(conflict());
        }
    }
    Ok(())
}

pub(super) async fn validate_definition(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let pools: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT DISTINCT schema_id, pool_id FROM inventory_quantity_targets WHERE target_table_id = $1 ORDER BY schema_id, pool_id",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for (schema_id, pool_id) in pools {
        super::configuration::lock(tx, schema_id).await?;
        load(tx, schema_id, pool_id).await?;
    }
    Ok(())
}
