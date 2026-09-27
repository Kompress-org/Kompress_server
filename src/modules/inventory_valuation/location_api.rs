use common::proto::komp_ac::inventory_valuation as api;
use sqlx::{PgPool, Row};
use tonic::Status;

use super::api_contract as contract;
use super::model::{Location, OpeningMode, RecordIdentity};
use super::operation_model::{AppliedOperation, AppliedPool, OperationKind, PreparedOperation};
use super::{calculation, operations, quantity_target, snapshot, tables};
use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::quantity_ledger::QuantityType;

pub(super) async fn adopt(
    pool: &PgPool,
    context: &OperationContext<'_>,
    mut input: api::AdoptLocationRequest,
) -> Result<api::Pool, Status> {
    operations::authorize(pool, context, None).await?;
    for table in [tables::QUANTITY_TARGETS, tables::OPERATIONS] {
        rbac::authorize_table_for_role(
            pool,
            context.role,
            context.profile_name,
            table,
            action::INSERT,
        )
        .await?;
    }
    rbac::authorize_table_for_role(
        pool,
        context.role,
        context.profile_name,
        "quantity_ledger",
        action::UPDATE,
    )
    .await?;
    if input.reason.trim().is_empty()
        || input.reason.len() > 2048
        || input.reason.chars().any(char::is_control)
    {
        return Err(Status::invalid_argument(
            "Enter a printable stock-location setup reason",
        ));
    }
    let key = contract::key(&input.request_key)?;
    let pool_id = contract::id(&input.pool_id)?;
    let record = input
        .location
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("Select the stock location"))?;
    let identity = RecordIdentity {
        table_id: contract::id(&record.table_id)?,
        row_id: contract::id(&record.row_id)?,
    };
    let mode = contract::mode(input.opening_mode)?;
    let quantity_type = match api::StockQuantityType::try_from(input.quantity_type) {
        Ok(api::StockQuantityType::Integer) => QuantityType::Integer,
        Ok(api::StockQuantityType::Decimal) => QuantityType::Decimal,
        _ => {
            return Err(Status::invalid_argument(
                "Choose integer or decimal stock quantities",
            ));
        }
    };
    let expected = contract::decimal(&input.existing_quantity)?;
    if input.ledger_name.is_empty() && mode == OpeningMode::CreateQuantity {
        input.ledger_name = format!(
            "inventory:{pool_id}:location:{}:{}",
            identity.table_id, identity.row_id
        );
    }
    let fingerprint = snapshot::fingerprint(&serde_json::json!({ "location_setup": input }))?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    let description = super::api::pool_description(&mut tx, schema, context.role, pool_id).await?;
    rbac::authorize_catalogue_read_on(&mut *tx, context.role, identity.table_id).await?;
    if let Some(row) = sqlx::query("SELECT request_fingerprint, result FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND request_key = $3")
        .bind(schema).bind(context.actor_id).bind(key).fetch_optional(&mut *tx).await.map_err(crate::error::internal)? {
        let previous: String = row.try_get("request_fingerprint").map_err(crate::error::internal)?;
        if previous != fingerprint { return Err(Status::already_exists("Inventory request key already has different inputs")); }
        let applied: AppliedOperation = serde_json::from_value(row.try_get("result").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
        if applied.pools.len() != 1 || applied.pools[0].pool_id != pool_id { return Err(Status::data_loss("Stock-location setup has inconsistent retained identity")); }
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(description);
    }
    let operation: i64 = sqlx::query_scalar("INSERT INTO inventory_operations (schema_id, actor_id, request_key, request_fingerprint, operation_kind, reason, state, result) VALUES ($1, $2, $3, $4, $5, $6, 'preparing', '{}') RETURNING id")
        .bind(schema).bind(context.actor_id).bind(key).bind(fingerprint).bind(OperationKind::AdoptPool.storage()).bind(&input.reason).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    quantity_target::adopt(
        &mut tx,
        calculation::Operation {
            schema_id: schema,
            actor_id: context.actor_id,
            id: operation,
        },
        quantity_target::Adoption {
            pool_id,
            location: Location::Site(identity),
            target: quantity_target::TargetSpec::Ledger {
                name: input.ledger_name,
                quantity_type,
            },
            mode,
            expected_quantity: expected,
        },
    )
    .await?;
    let prepared = PreparedOperation {
        format_version: 1,
        kind: OperationKind::AdoptPool,
        reason: input.reason,
        pools: vec![],
        accounting: None,
    };
    let applied = AppliedOperation {
        operation_id: operation,
        pools: vec![AppliedPool {
            pool_id,
            calculation_id: if description.calculation_id.is_empty() {
                0
            } else {
                contract::id(&description.calculation_id)?
            },
            generation: description
                .generation
                .parse()
                .map_err(crate::error::internal)?,
        }],
    };
    sqlx::query("UPDATE inventory_operations SET state = 'applied', prepared = $1, result = $2, applied_at = now() WHERE schema_id = $3 AND id = $4")
        .bind(serde_json::to_value(prepared).map_err(crate::error::internal)?).bind(serde_json::to_value(applied).map_err(crate::error::internal)?).bind(schema).bind(operation).execute(&mut *tx).await.map_err(crate::error::internal)?;
    let result = super::api::pool_description(&mut tx, schema, context.role, pool_id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}
