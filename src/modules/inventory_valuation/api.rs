use common::proto::komp_ac::inventory_valuation as api;
use sqlx::{Acquire, PgPool, Postgres, Row, Transaction};
use tonic::Status;

use super::api_contract as contract;
use super::configuration::Settings;
use super::model::*;
use super::operation_model::*;
use super::{accounting, calculation, impact, operations, quantity_target, snapshot, tables};
use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::catalog::shared::{table_resolution, table_source};
use crate::quantity_ledger::QuantityType;
use crate::table_definition::managed_table::ManagedTableKind;

async fn readable(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
) -> Result<bool, Status> {
    match rbac::authorize_catalogue_read_on(&mut **tx, role, table).await {
        Ok(()) => Ok(true),
        Err(error)
            if matches!(
                error.code(),
                tonic::Code::PermissionDenied | tonic::Code::NotFound
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

pub(super) async fn pool_description(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    role: &str,
    id: i64,
) -> Result<api::Pool, Status> {
    let row = sqlx::query("SELECT item_table_id, item_row_id, base_unit, currency, generation, active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2")
        .bind(schema).bind(id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory item pool not found in this profile"))?;
    let table: i64 = row
        .try_get("item_table_id")
        .map_err(crate::error::internal)?;
    rbac::authorize_catalogue_read_on(&mut **tx, role, table).await?;
    let source = table_source::load(&mut **tx, table).await?;
    let targets = quantity_target::load(tx, schema, id).await?;
    let unlocated = targets
        .iter()
        .find(|target| target.location == Location::Unlocated);
    let mut locations = Vec::new();
    for target in &targets {
        if matches!(target.location, Location::InTransit(_)) { continue; }
        let table_name = if let Location::Site(record) = target.location {
            rbac::authorize_catalogue_read_on(&mut **tx, role, record.table_id).await?;
            table_source::load(&mut **tx, record.table_id).await?.relation
        } else { String::new() };
        locations.push(api::StockTarget {
            id: target.id.to_string(), location: Some(contract::location_value(target.location)), table_name,
            opening_mode: match target.mode { OpeningMode::CreateQuantity => api::OpeningMode::CreateQuantity, OpeningMode::AttachExistingQuantity => api::OpeningMode::AttachExisting } as i32,
            adopted_quantity: target.adopted.normalize().to_string(),
            quantity_type: match target.quantity_type { QuantityType::Integer => api::StockQuantityType::Integer, QuantityType::Decimal => api::StockQuantityType::Decimal, QuantityType::Money => return Err(Status::data_loss("Physical stock target cannot use money quantities")) } as i32,
        });
    }
    Ok(api::Pool {
        locations,
        id: id.to_string(),
        item: Some(api::RecordReference {
            table_id: table.to_string(),
            row_id: row
                .try_get::<i64, _>("item_row_id")
                .map_err(crate::error::internal)?
                .to_string(),
        }),
        item_table_name: source.relation,
        unit: row.try_get("base_unit").map_err(crate::error::internal)?,
        currency: row.try_get("currency").map_err(crate::error::internal)?,
        generation: row
            .try_get::<i64, _>("generation")
            .map_err(crate::error::internal)?
            .to_string(),
        calculation_id: row
            .try_get::<Option<i64>, _>("active_calculation_id")
            .map_err(crate::error::internal)?
            .map(|id| id.to_string())
            .unwrap_or_default(),
        ledger_name: unlocated
            .map(|target| target.ledger_name.clone())
            .unwrap_or_default(),
        opening_mode: unlocated
            .map(|target| match target.mode {
                OpeningMode::CreateQuantity => api::OpeningMode::CreateQuantity,
                OpeningMode::AttachExistingQuantity => api::OpeningMode::AttachExisting,
            })
            .unwrap_or(api::OpeningMode::Unspecified) as i32,
        adopted_quantity: unlocated
            .map(|target| target.adopted.normalize().to_string())
            .unwrap_or_default(),
        quantity_type: unlocated.map(|target| match target.quantity_type {
            QuantityType::Integer => api::StockQuantityType::Integer,
            QuantityType::Decimal => api::StockQuantityType::Decimal,
            QuantityType::Money => api::StockQuantityType::Unspecified,
        }).unwrap_or(api::StockQuantityType::Unspecified) as i32,
    })
}

pub(super) async fn workspace(
    pool: &PgPool,
    context: &OperationContext<'_>,
) -> Result<api::Workspace, Status> {
    operations::authorize(pool, context, None).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    let rows = sqlx::query("SELECT definition.id, definition.table_name, definition.table_kind, profile.name AS profile FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE definition.deleted = FALSE AND (definition.schema_id = $1 OR profile.name = $2) ORDER BY profile.name, definition.table_name")
        .bind(schema).bind(table_resolution::GLOBAL_SCHEMA_NAME).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
    let mut output = api::Workspace::default();
    let (state, warnings) = refresh_status(&mut tx, context, schema).await?;
    output.refresh_state = state as i32;
    output.warnings = warnings;
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        if !readable(&mut tx, context.role, id).await? {
            continue;
        }
        let name: String = row.try_get("table_name").map_err(crate::error::internal)?;
        let kind: ManagedTableKind = row.try_get("table_kind").map_err(crate::error::internal)?;
        let reference = api::TableReference {
            id: id.to_string(),
            profile_name: row.try_get("profile").map_err(crate::error::internal)?,
            name: name.clone(),
        };
        if tables::EDITABLE.contains(&name.as_str())
            && reference.profile_name == context.profile_name
        {
            output.configuration_tables.push(reference);
        } else if kind == ManagedTableKind::Dynamic {
            output.document_tables.push(api::DocumentTable {
                table: Some(reference.clone()), fields: super::binding_api::fields(&mut tx, id).await?,
            });
            output.item_tables.push(reference);
        }
    }
    if output.configuration_tables.iter().any(|table| table.name == tables::BINDINGS) {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE ORDER BY id")
            .bind(schema).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for id in ids {
            let mut read = tx.begin().await.map_err(crate::error::internal)?;
            match super::binding_api::read(&mut read, schema, context.role, id).await {
                Ok(binding) => { read.commit().await.map_err(crate::error::internal)?; output.bindings.push(binding); }
                Err(error) => {
                    read.rollback().await.map_err(crate::error::internal)?;
                    if error.code() != tonic::Code::PermissionDenied {
                        output.refresh_state = api::RefreshState::Incomplete as i32;
                        output.warnings.push(api::RefreshWarning { problem: format!("Inventory binding {id}: {}", error.message()),
                            correction: "Correct the inventory mapping and refresh inventory.".into(), records: Vec::new() });
                    }
                }
            }
        }
    }
    let configured: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inventory_settings WHERE schema_id = $1 AND deleted = FALSE)",
    )
    .bind(schema)
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    output.configured = configured;
    if configured {
        let settings = Settings::load(&mut *tx, schema).await?;
        output.currency = settings.currency;
        output.cutover = Some(contract::time_value(settings.cutover));
        output.accounting_enabled = settings.accounting_enabled;
        output.sales_enabled = settings.sales_enabled;
        let pools: Vec<(i64, i64)> = sqlx::query_as(
            "SELECT id, item_table_id FROM inventory_pools WHERE schema_id = $1 ORDER BY id",
        )
        .bind(schema)
        .fetch_all(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
        for (id, table) in pools {
            if readable(&mut tx, context.role, table).await? {
                let mut read = tx.begin().await.map_err(crate::error::internal)?;
                match pool_description(&mut read, schema, context.role, id).await {
                    Ok(pool) => { read.commit().await.map_err(crate::error::internal)?; output.pools.push(pool); }
                    Err(error) => {
                        read.rollback().await.map_err(crate::error::internal)?;
                        output.refresh_state = api::RefreshState::Incomplete as i32;
                        output.warnings.push(api::RefreshWarning { problem: format!("Inventory item {id}: {}", error.message()),
                            correction: "Correct the ERP item or inventory quantity mapping, then refresh inventory.".into(), records: Vec::new() });
                    }
                }
            }
        }
    }
    let recent = sqlx::query("SELECT id, state, prepared FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND operation_kind <> $3 AND state IN ('ready', 'applied', 'cancelled') ORDER BY id DESC LIMIT 50")
        .bind(schema).bind(context.actor_id).bind(OperationKind::AdoptPool.storage()).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
    for row in recent {
        let prepared: PreparedOperation =
            serde_json::from_value(row.try_get("prepared").map_err(crate::error::internal)?)
                .map_err(crate::error::internal)?;
        let mut allowed = true;
        for plan in &prepared.pools {
            let item_table: i64 = sqlx::query_scalar(
                "SELECT item_table_id FROM inventory_pools WHERE schema_id = $1 AND id = $2",
            )
            .bind(schema)
            .bind(plan.pool_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
            if !readable(&mut tx, context.role, item_table).await? {
                allowed = false;
                break;
            }
            if !plan.accounting.is_empty()
                && rbac::authorize_journal_for_role(
                    context.role,
                    context.profile_name,
                    action::READ,
                )
                .is_err()
            {
                allowed = false;
                break;
            }
        }
        if allowed {
            output.operations.push(api::OperationSummary {
                operation_id: row
                    .try_get::<i64, _>("id")
                    .map_err(crate::error::internal)?
                    .to_string(),
                reason: prepared.reason,
                state: match OperationState::parse(
                    &row.try_get::<String, _>("state")
                        .map_err(crate::error::internal)?,
                )? {
                    OperationState::Ready => api::OperationState::Ready,
                    OperationState::Applied => api::OperationState::Applied,
                    OperationState::Cancelled => api::OperationState::Cancelled,
                    OperationState::Preparing => {
                        return Err(Status::data_loss(
                            "Incomplete inventory preview in recent operations",
                        ));
                    }
                } as i32,
            });
        }
    }
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(output)
}

pub(super) async fn create_pool(
    pool: &PgPool,
    context: &OperationContext<'_>,
    mut input: api::CreatePoolRequest,
) -> Result<api::Pool, Status> {
    operations::authorize(pool, context, None).await?;
    for table in [tables::POOLS, tables::QUANTITY_TARGETS, tables::OPERATIONS] {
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
        action::READ,
    )
    .await?;
    let request_key = contract::key(&input.request_key)?;
    if input.unit.trim() != input.unit
        || input.unit.is_empty()
        || input.unit.chars().count() > 32
        || input.unit.chars().any(char::is_control)
        || input.reason.trim().is_empty()
        || input.reason.len() > 2048
        || input.reason.chars().any(char::is_control)
    {
        return Err(Status::invalid_argument(
            "Choose an explicit base unit and a printable stock-adoption reason",
        ));
    }
    let item = input
        .item
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("Choose the item catalogue row"))?;
    let identity = RecordIdentity {
        table_id: contract::id(&item.table_id)?,
        row_id: contract::id(&item.row_id)?,
    };
    let mode = contract::mode(input.opening_mode)?;
    if input.ledger_name.is_empty() && mode == OpeningMode::CreateQuantity {
        input.ledger_name = format!("inventory:{}:{}", identity.table_id, identity.row_id);
    }
    let expected = contract::decimal(&input.existing_quantity)?;
    let target = super::api_contract::quantity_target(input.column_target.as_ref(), &input.ledger_name, input.quantity_type)?;
    let request_fingerprint =
        snapshot::fingerprint(&serde_json::to_value(&input).map_err(crate::error::internal)?)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    rbac::authorize_catalogue_read_on(&mut *tx, context.role, identity.table_id).await?;
    if let Some(row) = sqlx::query("SELECT request_fingerprint, result FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND request_key = $3")
        .bind(schema).bind(context.actor_id).bind(request_key).fetch_optional(&mut *tx).await.map_err(crate::error::internal)? {
        if row.try_get::<String, _>("request_fingerprint").map_err(crate::error::internal)? != request_fingerprint { return Err(Status::already_exists("Inventory request key already has different inputs")); }
        let applied: AppliedOperation = serde_json::from_value(row.try_get("result").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
        let first = applied.pools.first().ok_or_else(|| Status::data_loss("Inventory adoption has no retained pool"))?;
        let result = pool_description(&mut tx, schema, context.role, first.pool_id).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(result);
    }
    let settings = Settings::load(&mut *tx, schema).await?;
    let source = table_source::load(&mut *tx, identity.table_id).await?;
    if source.schema_id != schema && source.schema != table_resolution::GLOBAL_SCHEMA_NAME {
        return Err(Status::invalid_argument(
            "Item catalogue belongs to another profile",
        ));
    }
    let kind: ManagedTableKind =
        sqlx::query_scalar("SELECT table_kind FROM table_definitions WHERE id = $1")
            .bind(identity.table_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
    if kind != ManagedTableKind::Dynamic {
        return Err(Status::invalid_argument(
            "Choose an item from a user-defined catalogue",
        ));
    }
    if crate::tables_data::read_source_record(&mut *tx, identity.table_id, identity.row_id, &[]).await?.deleted {
        return Err(Status::not_found("Item catalogue row is unavailable"));
    }
    let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_pools WHERE schema_id = $1 AND item_table_id = $2 AND item_row_id = $3)")
        .bind(schema).bind(identity.table_id).bind(identity.row_id).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if duplicate {
        return Err(Status::already_exists(
            "This item already has an inventory cost pool in the profile",
        ));
    }
    let operation_id: i64 = sqlx::query_scalar("INSERT INTO inventory_operations (schema_id, actor_id, request_key, request_fingerprint, operation_kind, reason, state, result) VALUES ($1, $2, $3, $4, $5, $6, 'preparing', '{}') RETURNING id")
        .bind(schema).bind(context.actor_id).bind(request_key).bind(request_fingerprint).bind(OperationKind::AdoptPool.storage()).bind(&input.reason).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    let id: i64 = sqlx::query_scalar("INSERT INTO inventory_pools (schema_id, item_table_id, item_row_id, base_unit, currency) VALUES ($1, $2, $3, $4, $5) RETURNING id")
        .bind(schema).bind(identity.table_id).bind(identity.row_id).bind(&input.unit).bind(&settings.currency).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if let quantity_target::TargetSpec::Column(column) = &target {
        rbac::authorize_catalogue_on(&mut *tx, context.role, column.row.table_id, action::READ).await?;
    }
    quantity_target::adopt(
        &mut tx,
        calculation::Operation {
            schema_id: schema,
            actor_id: context.actor_id,
            id: operation_id,
        },
        quantity_target::Adoption {
            pool_id: id,
            location: Location::Unlocated,
            target,
            mode,
            expected_quantity: expected,
        },
    )
    .await?;
    let prepared = PreparedOperation {
        document_accounting: vec![],
        format_version: 1,
        kind: OperationKind::AdoptPool,
        reason: input.reason,
        pools: vec![],
        accounting: None,
    };
    let applied = AppliedOperation {
        operation_id,
        pools: vec![AppliedPool {
            pool_id: id,
            calculation_id: 0,
            generation: 0,
        }],
    };
    sqlx::query("UPDATE inventory_operations SET state = 'applied', prepared = $1, result = $2, applied_at = now() WHERE schema_id = $3 AND id = $4")
        .bind(serde_json::to_value(prepared).map_err(crate::error::internal)?).bind(serde_json::to_value(applied).map_err(crate::error::internal)?).bind(schema).bind(operation_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
    let result = pool_description(&mut tx, schema, context.role, id).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn preview(
    pool: &PgPool,
    context: &OperationContext<'_>,
    preview: Preview,
) -> Result<api::OperationPreview, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let result = preview_on(&mut tx, context, preview).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn preview_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, context: &OperationContext<'_>, preview: Preview,
) -> Result<api::OperationPreview, Status> {
    let schema = operations::scope(tx, context.profile_name).await?;
    let mut result = api::OperationPreview {
        operation_id: preview.operation_id.to_string(),
        fingerprint: preview.fingerprint,
        reason: preview.prepared.reason,
        state: match preview.state {
            OperationState::Ready => api::OperationState::Ready,
            OperationState::Applied => api::OperationState::Applied,
            OperationState::Cancelled => api::OperationState::Cancelled,
            OperationState::Preparing => {
                return Err(Status::failed_precondition(
                    "Inventory preparation has not completed",
                ));
            }
        } as i32,
        pools: Vec::new(),
    };
    for plan in preview.prepared.pools {
        let pool = pool_description(tx, schema, context.role, plan.pool_id).await?;
        let current =
            calculation::load(&mut **tx, schema, plan.pool_id, plan.calculation_id).await?;
        let after = current.snapshot.verify()?;
        let before = match current.previous_id {
            Some(id) => calculation::load(&mut **tx, schema, plan.pool_id, id)
                .await?
                .snapshot
                .verify()?,
            None => snapshot::Inputs::new(after.pool.clone(), vec![], vec![]).evaluate()?,
        };
        let difference = impact::compare(&before, &after)?;
        let mut explained = current.snapshot.inputs().events().to_vec();
        explained.extend(plan.corrections.iter().flatten().filter(|correction| correction.after.is_none()).map(|correction| correction.before.clone()));
        let evidence = super::explanations::load(
            tx, schema, plan.pool_id, context.role, &explained,
            Some((&plan.events, preview.operation_id, &result.reason)),
        ).await?;
        let mut events = contract::movements(
            &plan.events.iter().map(|event| event.event.clone()).collect::<Vec<_>>(), &after,
        );
        for event in &mut events {
            event.evidence = evidence.get(&EventId(contract::id(&event.event_id)?)).cloned();
        }
        result.pools.push(api::PoolImpact {
            pool: Some(pool),
            pool_id: plan.pool_id.to_string(),
            calculation_id: current.id.to_string(),
            before: Some(contract::amounts(
                before.acquisition,
                before.carrying,
                before.provisional,
            )),
            after: Some(contract::amounts(
                after.acquisition,
                after.carrying,
                after.provisional,
            )),
            movements: difference
                .movements
                .iter()
                .map(|change| api::MovementImpact {
                    event_id: change.event.0.to_string(),
                    before: change.before.as_ref().map(|value| {
                        contract::amounts(value.acquisition, value.carrying, value.provisional)
                    }),
                    after: change.after.as_ref().map(|value| {
                        contract::amounts(value.acquisition, value.carrying, value.provisional)
                    }),
                    carrying_delta: change.carrying_delta.amount().normalize().to_string(),
                    allocations_changed: change.allocation_changed,
                    evidence: evidence.get(&change.event).cloned(),
                })
                .collect(),
            events,
            corrections: plan.corrections.iter().flatten().map(|correction| contract::movement_revision(preview.operation_id, current.id, &result.reason, correction)).collect(),
            physical_before: before.physical.iter().map(|(location, quantity)| api::PhysicalQuantity { location: Some(contract::location_value(*location)), quantity: quantity.normalize().to_string() }).collect(),
            physical_after: after.physical.iter().map(|(location, quantity)| api::PhysicalQuantity { location: Some(contract::location_value(*location)), quantity: quantity.normalize().to_string() }).collect(),
            accounting: plan
                .accounting
                .iter()
                .map(|value| Ok(api::AccountingEffect {
                    event_id: value.change.event.0.to_string(),
                    obligation_id: value.id.to_string(),
                    carrying_delta: value.change.carrying_delta.amount().normalize().to_string(),
                    posting_delta: value.posting_delta()?.amount().normalize().to_string(),
                    currency: value.change.carrying_delta.currency().iso_alpha_code.into(),
                    state: match value.state {
                        accounting::ObligationState::Pending => api::AccountingState::Pending,
                        accounting::ObligationState::Posted => api::AccountingState::Posted,
                        accounting::ObligationState::NoMonetaryEffect => {
                            api::AccountingState::NoMonetaryEffect
                        }
                    } as i32,
                    business_date: value.business_date.0.to_string(),
                    posting_date: value
                        .recognition
                        .as_ref()
                        .map(|date| date.posting.0.to_string())
                        .unwrap_or_default(),
                }))
                .collect::<Result<Vec<_>, Status>>()?,
        });
    }
    Ok(result)
}

pub(super) fn applied(result: AppliedOperation) -> api::AppliedOperation {
    api::AppliedOperation {
        operation_id: result.operation_id.to_string(),
        pools: result
            .pools
            .into_iter()
            .map(|pool| api::AppliedPool {
                pool_id: pool.pool_id.to_string(),
                calculation_id: if pool.calculation_id > 0 {
                    pool.calculation_id.to_string()
                } else {
                    String::new()
                },
                generation: pool.generation.to_string(),
            })
            .collect(),
    }
}

pub(super) async fn position(
    pool: &PgPool,
    context: &OperationContext<'_>,
    input: api::PositionRequest,
) -> Result<api::Position, Status> {
    operations::authorize(pool, context, None).await?;
    let id = contract::id(&input.pool_id)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    let description = pool_description(&mut tx, schema, context.role, id).await?;
    let calculation_id = if input.calculation_id.is_empty() {
        description.calculation_id.clone()
    } else {
        input.calculation_id
    };
    let mut result = api::Position {
        refresh_state: refresh_status(&mut tx, context, schema).await?.0 as i32,
        pool: Some(description),
        calculation_id: calculation_id.clone(),
        ..Default::default()
    };
    if !calculation_id.is_empty() {
        let calculation =
            calculation::load(&mut *tx, schema, id, contract::id(&calculation_id)?).await?;
        if !matches!(
            calculation.state,
            CalculationState::Active | CalculationState::Superseded
        ) {
            return Err(Status::failed_precondition(
                "Choose an activated inventory calculation for historical reads",
            ));
        }
        let full = calculation.snapshot.verify()?;
        let cutoff = input.cutoff.map(contract::time).transpose()?;
        let replay = match cutoff {
            Some(cutoff) => calculation.snapshot.inputs().at(cutoff)?,
            None => full,
        };
        let mut events: Vec<_> = calculation
            .snapshot
            .inputs()
            .events()
            .iter()
            .filter(|event| cutoff.is_none_or(|cutoff| event.order.time <= cutoff))
            .cloned()
            .collect();
        for event in &mut events {
            if let Some(cost) = calculation.snapshot.inputs().cost_revisions().iter().rev().find(|cost| cost.receipt == event.id) {
                match &mut event.movement {
                    Movement::Receipt { portions, .. } | Movement::Opening { portions, .. } => *portions = cost.portions.clone(),
                    _ => {}
                }
            }
        }
        events.sort_by_key(|event| event.order);
        for (operation, revision, reason, correction) in super::movement_corrections::history(&mut tx, schema, id, calculation.expected_generation).await? {
            if cutoff.is_some_and(|cutoff| correction.before.order.time > cutoff && correction.after.as_ref().is_none_or(|after| after.order.time > cutoff)) { continue; }
            super::explanations::load(&mut tx, schema, id, context.role, std::slice::from_ref(&correction.before), None).await?;
            result.corrections.push(contract::movement_revision(operation, revision, &reason, &correction));
        }
        let evidence = super::explanations::load(&mut tx, schema, id, context.role, &events, None).await?;
        result.movements = contract::movements(&events, &replay);
        for movement in &mut result.movements {
            movement.evidence = evidence.get(&EventId(contract::id(&movement.event_id)?)).cloned();
            if !movement.accepted_cost_revision_id.is_empty() {
                let revision = contract::id(&movement.accepted_cost_revision_id)?;
                movement.cost_revision_reason = calculation.snapshot.inputs().cost_revisions().iter()
                    .find(|cost| cost.id == revision)
                    .ok_or_else(|| Status::data_loss("Accepted inventory cost revision is missing"))?.reason.clone();
            }
        }
        result.remaining = Some(contract::amounts(
            replay.acquisition,
            replay.carrying,
            replay.provisional,
        ));
        result.physical = replay
            .physical
            .iter()
            .map(|(location, quantity)| api::PhysicalQuantity {
                location: Some(contract::location_value(*location)),
                quantity: quantity.normalize().to_string(),
            })
            .collect();
        result.layers = replay
            .layers
            .iter()
            .filter(|layer| !layer.balance.available().is_zero())
            .map(|layer| api::Layer {
                incoming_event_id: layer.id.incoming.0.to_string(),
                portion: layer.id.portion,
                receipt_event_id: layer.receipt.0.to_string(),
                quantity: layer.balance.available().normalize().to_string(),
                amounts: Some(contract::amounts(
                    layer.balance.acquisition(),
                    layer.balance.carrying(),
                    layer.finality.is_provisional(),
                )),
                available_from: Some(contract::time_value(layer.available_from.time)),
            })
            .collect();
    }
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}


async fn erp_snapshot(
    tx: &mut Transaction<'_, Postgres>, context: &OperationContext<'_>, schema: i64,
) -> Result<serde_json::Value, Status> {
    let tables: Vec<i64> = sqlx::query_scalar(
        "SELECT source_table_id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE
         UNION SELECT header_table_id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND header_table_id IS NOT NULL
         UNION SELECT item_table_id FROM inventory_pools WHERE schema_id = $1
         UNION SELECT target_table_id FROM inventory_quantity_targets WHERE schema_id = $1 AND target_table_id IS NOT NULL ORDER BY 1",
    ).bind(schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut documents = Vec::new();
    let mut postings = Vec::new();
    for table in tables {
        rbac::authorize_catalogue_read_on(&mut **tx, context.role, table).await?;
        let rows = crate::tables_data::source_revisions(&mut **tx, table).await?;
        for (row, _, _) in &rows {
            postings.push(accounting::capture_document_posting(tx, context.profile_name, schema, table, *row).await?);
        }
        documents.push((table, rows));
    }
    let targets: Vec<String> = sqlx::query_scalar("SELECT ledger_name FROM inventory_quantity_targets WHERE schema_id = $1 ORDER BY id")
        .bind(schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut quantities = Vec::new();
    for name in targets {
        let entry = crate::quantity_ledger::ledger::read_current_quantity_in_transaction(tx, context.profile_name, &name).await?;
        quantities.push((name, entry.map(|entry| (entry.id, entry.balance.to_string(), entry.unit))));
    }
    let bindings: Vec<(i64, i64)> = sqlx::query_as("SELECT id, row_revision FROM inventory_bindings WHERE schema_id = $1 ORDER BY id")
        .bind(schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let settings = Settings::load(&mut **tx, schema).await?;
    let accounting_revisions = if settings.accounting_enabled {
        rbac::authorize_journal_for_role(context.role, context.profile_name, action::READ)?;
        crate::modules::accounting::inventory::posting_revisions(tx, schema).await?
    } else { Vec::new() };
    Ok(serde_json::json!({ "accounting_revisions": accounting_revisions, "documents": documents, "quantities": quantities, "postings": postings, "bindings": bindings,
        "settings": settings.snapshot() }))
}

async fn refresh_status(
    tx: &mut Transaction<'_, Postgres>, context: &OperationContext<'_>, schema: i64,
) -> Result<(api::RefreshState, Vec<api::RefreshWarning>), Status> {
    let saved: Option<(Option<serde_json::Value>, Option<String>, serde_json::Value)> = sqlx::query_as(
        "SELECT refresh_snapshot, refresh_warning, refresh_records FROM inventory_settings WHERE schema_id = $1 AND deleted = FALSE",
    ).bind(schema).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some((snapshot, warning, records)) = saved else { return Ok((api::RefreshState::Incomplete, Vec::new())); };
    let state = if snapshot.is_some() { api::RefreshState::Stale } else { api::RefreshState::Incomplete };
    let records: Vec<api::RecordReference> = serde_json::from_value(records).map_err(crate::error::internal)?;
    for record in &records {
        if !readable(tx, context.role, contract::id(&record.table_id)?).await? {
            return Ok((state, vec![api::RefreshWarning { problem: "Inventory refresh reported problems in restricted source records.".into(), correction: "Ask an authorized user to correct the ERP facts and refresh inventory.".into(), records: Vec::new() }]));
        }
    }
    if let Some(problem) = warning {
        return Ok((state, vec![api::RefreshWarning { problem, correction: "Correct the affected ERP documents or quantities, or inventory valuation settings, then refresh inventory.".into(), records }]));
    }
    let mut read = tx.begin().await.map_err(crate::error::internal)?;
    let current = erp_snapshot(&mut read, context, schema).await;
    if current.is_ok() { read.commit().await.map_err(crate::error::internal)?; }
    else { read.rollback().await.map_err(crate::error::internal)?; }
    match current {
        Ok(current) if snapshot.as_ref() == Some(&current) => Ok((api::RefreshState::Current, Vec::new())),
        _ => Ok((state, vec![api::RefreshWarning { problem: "ERP facts or valuation settings have changed, or inventory has not been refreshed.".into(), correction: "Refresh inventory to calculate current results.".into(), records: Vec::new() }])),
    }
}

pub(super) async fn refresh(pool: &PgPool, context: &OperationContext<'_>) -> Result<api::Workspace, Status> {
    operations::authorize(pool, context, Some(OperationKind::CorrectMovements)).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    Settings::load(&mut *tx, schema).await?;
    let mut attempt = tx.begin().await.map_err(crate::error::internal)?;
    let mut records = Vec::new();
    let result = async {
        let sources: Vec<i64> = sqlx::query_scalar("SELECT DISTINCT source_table_id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE ORDER BY source_table_id")
            .bind(schema).fetch_all(&mut *attempt).await.map_err(crate::error::internal)?;
        for table in sources {
            rbac::authorize_catalogue_read_on(&mut *attempt, context.role, table).await?;
            for row in crate::tables_data::source_record_ids(&mut *attempt, table).await? {
                records.push(api::RecordReference { table_id: table.to_string(), row_id: row.to_string() });
            }
        }
        super::documents::refresh_sources(&mut attempt, context, schema).await?;
        let pools: Vec<(i64, Option<i64>)> = sqlx::query_as("SELECT id, active_calculation_id FROM inventory_pools WHERE schema_id = $1 ORDER BY id")
            .bind(schema).fetch_all(&mut *attempt).await.map_err(crate::error::internal)?;
        for (pool_id, calculation_id) in pools {
            let calculation_id = calculation_id.ok_or_else(|| Status::failed_precondition(format!("Inventory item {pool_id} has no calculable source movements")))?;
            let calculation = calculation::load(&mut *attempt, schema, pool_id, calculation_id).await?;
            let result = calculation.snapshot.verify()?;
            for target in quantity_target::load(&mut attempt, schema, pool_id).await? {
                if matches!(target.location, Location::InTransit(_)) { continue; }
                let entry = crate::quantity_ledger::ledger::read_current_quantity_in_transaction(&mut attempt, context.profile_name, &target.ledger_name).await?;
                let actual = entry.map_or(rust_decimal::Decimal::ZERO, |entry| entry.balance);
                let expected = result.physical.get(&target.location).copied().unwrap_or_default();
                if actual != expected {
                    return Err(Status::failed_precondition(format!("Inventory item {pool_id}, quantity {}: ERP quantity {actual} differs from document quantity {expected}. Correct ERP quantities or source documents.", target.ledger_name)));
                }
            }
        }
        erp_snapshot(&mut attempt, context, schema).await
    }.await;
    match result {
        Ok(snapshot) => {
            attempt.commit().await.map_err(crate::error::internal)?;
            sqlx::query("UPDATE inventory_settings SET refresh_snapshot = $1, refresh_warning = NULL, refresh_records = '[]', refreshed_at = CURRENT_TIMESTAMP WHERE schema_id = $2 AND deleted = FALSE")
                .bind(snapshot).bind(schema).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
        Err(error) => {
            attempt.rollback().await.map_err(crate::error::internal)?;
            sqlx::query("UPDATE inventory_settings SET refresh_warning = $1, refresh_records = $3 WHERE schema_id = $2 AND deleted = FALSE")
                .bind(error.message()).bind(schema).bind(serde_json::to_value(&records).map_err(crate::error::internal)?).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
    }
    tx.commit().await.map_err(crate::error::internal)?;
    workspace(pool, context).await
}
