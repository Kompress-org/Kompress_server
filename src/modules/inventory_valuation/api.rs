use common::proto::komp_ac::inventory_valuation as api;
use sqlx::{Acquire, PgPool, Postgres, Row, Transaction};
use tonic::Status;

use super::api_contract as contract;
use super::configuration::Settings;
use super::documents::{RefreshFailure, WarningReason, WarningRole, WarningTarget};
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
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-4e487988372b"))?;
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
        if matches!(target.location, Location::InTransit(_)) {
            continue;
        }
        let table_name = if let Location::Site(record) = target.location {
            rbac::authorize_catalogue_read_on(&mut **tx, role, record.table_id).await?;
            table_source::load(&mut **tx, record.table_id)
                .await?
                .relation
        } else {
            String::new()
        };
        locations.push(api::StockTarget {
            id: target.id.to_string(),
            location: Some(contract::location_value(target.location)),
            table_name,
            opening_mode: match target.mode {
                OpeningMode::CreateQuantity => api::OpeningMode::CreateQuantity,
                OpeningMode::AttachExistingQuantity => api::OpeningMode::AttachExisting,
            } as i32,
            adopted_quantity: target.adopted.normalize().to_string(),
            quantity_type: match target.quantity_type {
                QuantityType::Integer => api::StockQuantityType::Integer,
                QuantityType::Decimal => api::StockQuantityType::Decimal,
                QuantityType::Money => {
                    return Err(crate::i18n::status(
                        tonic::Code::DataLoss,
                        "server-e89529ae29f7",
                    ));
                }
            } as i32,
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
        quantity_type: unlocated
            .map(|target| match target.quantity_type {
                QuantityType::Integer => api::StockQuantityType::Integer,
                QuantityType::Decimal => api::StockQuantityType::Decimal,
                QuantityType::Money => api::StockQuantityType::Unspecified,
            })
            .unwrap_or(api::StockQuantityType::Unspecified) as i32,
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
                table: Some(reference.clone()),
                fields: super::binding_api::fields(&mut tx, id).await?,
            });
            output.item_tables.push(reference);
        }
    }
    if output
        .configuration_tables
        .iter()
        .any(|table| table.name == tables::BINDINGS)
    {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE ORDER BY id")
            .bind(schema).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for id in ids {
            let mut read = tx.begin().await.map_err(crate::error::internal)?;
            match super::binding_api::read(&mut read, schema, context.role, id).await {
                Ok(binding) => {
                    read.commit().await.map_err(crate::error::internal)?;
                    output.bindings.push(binding);
                }
                Err(error) => {
                    read.rollback().await.map_err(crate::error::internal)?;
                    if error.code() != tonic::Code::PermissionDenied {
                        output.refresh_state = api::RefreshState::Incomplete as i32;
                        let targets = super::documents::configuration_targets(
                            &mut tx,
                            schema,
                            tables::BINDINGS,
                            &[id],
                        )
                        .await?;
                        let records = warning_targets(&mut tx, context.role, &targets).await?;
                        output
                            .warnings
                            .push(visible_warning(WarningReason::InvalidMapping, records));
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
    if !configured {
        output.warnings.push(visible_warning(
            WarningReason::SettingsCardinality,
            Vec::new(),
        ));
    }
    if configured {
        let mut read = tx.begin().await.map_err(crate::error::internal)?;
        match Settings::load_attributed(&mut *read, schema).await {
            Ok(settings) => {
                read.commit().await.map_err(crate::error::internal)?;
                output.currency = settings.currency;
                output.cutover = Some(contract::time_value(settings.cutover));
                output.accounting_enabled = settings.accounting_enabled;
                output.sales_enabled = settings.sales_enabled;
            }
            Err(error) => {
                read.rollback().await.map_err(crate::error::internal)?;
                output.refresh_state = api::RefreshState::Incomplete as i32;
                let targets = super::documents::settings_targets(&mut tx, schema).await?;
                let records = warning_targets(&mut tx, context.role, &targets).await?;
                output.warnings.push(visible_warning(error.reason, records));
            }
        }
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
                    Ok(pool) => {
                        read.commit().await.map_err(crate::error::internal)?;
                        output.pools.push(pool);
                    }
                    Err(_error) => {
                        read.rollback().await.map_err(crate::error::internal)?;
                        output.refresh_state = api::RefreshState::Incomplete as i32;
                        let targets = super::documents::configuration_targets(
                            &mut tx,
                            schema,
                            tables::POOLS,
                            &[id],
                        )
                        .await?;
                        let records = warning_targets(&mut tx, context.role, &targets).await?;
                        output.warnings.push(visible_warning(
                            WarningReason::InvalidQuantityMapping,
                            records,
                        ));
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
                && crate::capabilities::for_schema_on(&mut *tx, schema)
                    .await?
                    .inventory_accounting_engine()?
                    .authorize_inventory_accounting_read(context.role, context.profile_name)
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
                        return Err(crate::i18n::status(
                            tonic::Code::DataLoss,
                            "server-abfdfcfd7d15",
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
    input: api::CreatePoolRequest,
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-764e26baff35",
        ));
    }
    let item = input
        .item
        .as_ref()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-41bd44f32e4c"))?;
    let identity = RecordIdentity {
        table_id: contract::id(&item.table_id)?,
        row_id: contract::id(&item.row_id)?,
    };
    let expected = contract::decimal(&input.existing_quantity)?;
    let target = super::api_contract::quantity_target(
        input.column_target.as_ref(),
        &input.ledger_name,
        input.quantity_type,
    )?;
    let request_fingerprint =
        snapshot::fingerprint(&serde_json::to_value(&input).map_err(crate::error::internal)?)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    rbac::authorize_catalogue_read_on(&mut *tx, context.role, identity.table_id).await?;
    if let Some(row) = sqlx::query("SELECT request_fingerprint, result FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND request_key = $3")
        .bind(schema).bind(context.actor_id).bind(request_key).fetch_optional(&mut *tx).await.map_err(crate::error::internal)? {
        if row.try_get::<String, _>("request_fingerprint").map_err(crate::error::internal)? != request_fingerprint { return Err(crate::i18n::status(tonic::Code::AlreadyExists, "server-f33f07f67c43")); }
        let applied: AppliedOperation = serde_json::from_value(row.try_get("result").map_err(crate::error::internal)?).map_err(crate::error::internal)?;
        let first = applied.pools.first().ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-eb6ee50fb678"))?;
        let result = pool_description(&mut tx, schema, context.role, first.pool_id).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(result);
    }
    let settings = Settings::load(&mut *tx, schema).await?;
    let source = table_source::load(&mut *tx, identity.table_id).await?;
    if source.schema_id != schema && source.schema != table_resolution::GLOBAL_SCHEMA_NAME {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-5f45d234dc8e",
        ));
    }
    let kind: ManagedTableKind =
        sqlx::query_scalar("SELECT table_kind FROM table_definitions WHERE id = $1")
            .bind(identity.table_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::error::internal)?;
    if kind != ManagedTableKind::Dynamic {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7c0c2e4a591d",
        ));
    }
    if crate::tables_data::read_source_record(&mut *tx, identity.table_id, identity.row_id, &[])
        .await?
        .deleted
    {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-f946f771df7c",
        ));
    }
    let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_pools WHERE schema_id = $1 AND item_table_id = $2 AND item_row_id = $3)")
        .bind(schema).bind(identity.table_id).bind(identity.row_id).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if duplicate {
        return Err(crate::i18n::status(
            tonic::Code::AlreadyExists,
            "server-728b040771be",
        ));
    }
    let operation_id: i64 = sqlx::query_scalar("INSERT INTO inventory_operations (schema_id, actor_id, request_key, request_fingerprint, operation_kind, reason, state, result) VALUES ($1, $2, $3, $4, $5, $6, 'preparing', '{}') RETURNING id")
        .bind(schema).bind(context.actor_id).bind(request_key).bind(request_fingerprint).bind(OperationKind::AdoptPool.storage()).bind(&input.reason).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    let id: i64 = sqlx::query_scalar("INSERT INTO inventory_pools (schema_id, item_table_id, item_row_id, base_unit, currency) VALUES ($1, $2, $3, $4, $5) RETURNING id")
        .bind(schema).bind(identity.table_id).bind(identity.row_id).bind(&input.unit).bind(&settings.currency).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    if let quantity_target::TargetSpec::Column(column) = &target {
        rbac::authorize_catalogue_on(&mut *tx, context.role, column.row.table_id, action::READ)
            .await?;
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
            mode: OpeningMode::AttachExistingQuantity,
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
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    context: &OperationContext<'_>,
    preview: Preview,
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
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-a494afbdeeaf",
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
        explained.extend(
            plan.corrections
                .iter()
                .flatten()
                .filter(|correction| correction.after.is_none())
                .map(|correction| correction.before.clone()),
        );
        let evidence = super::explanations::load(
            tx,
            schema,
            plan.pool_id,
            context.role,
            &explained,
            Some((&plan.events, preview.operation_id, &result.reason)),
        )
        .await?;
        let mut events = contract::movements(
            &plan
                .events
                .iter()
                .map(|event| event.event.clone())
                .collect::<Vec<_>>(),
            &after,
        );
        for event in &mut events {
            event.evidence = evidence
                .get(&EventId(contract::id(&event.event_id)?))
                .cloned();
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
            corrections: plan
                .corrections
                .iter()
                .flatten()
                .map(|correction| {
                    contract::movement_revision(
                        preview.operation_id,
                        current.id,
                        &result.reason,
                        correction,
                    )
                })
                .collect(),
            physical_before: before
                .physical
                .iter()
                .map(|(location, quantity)| api::PhysicalQuantity {
                    location: Some(contract::location_value(*location)),
                    quantity: quantity.normalize().to_string(),
                })
                .collect(),
            physical_after: after
                .physical
                .iter()
                .map(|(location, quantity)| api::PhysicalQuantity {
                    location: Some(contract::location_value(*location)),
                    quantity: quantity.normalize().to_string(),
                })
                .collect(),
            accounting: plan
                .accounting
                .iter()
                .map(|value| {
                    Ok(api::AccountingEffect {
                        event_id: value.change.event.0.to_string(),
                        obligation_id: value.id.to_string(),
                        carrying_delta: value
                            .change
                            .carrying_delta
                            .amount()
                            .normalize()
                            .to_string(),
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
                    })
                })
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-239756e6177f",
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
            if let Some(cost) = calculation
                .snapshot
                .inputs()
                .cost_revisions()
                .iter()
                .rev()
                .find(|cost| cost.receipt == event.id)
            {
                match &mut event.movement {
                    Movement::Receipt { portions, .. } | Movement::Opening { portions, .. } => {
                        *portions = cost.portions.clone()
                    }
                    _ => {}
                }
            }
        }
        events.sort_by_key(|event| event.order);
        for (operation, revision, reason, correction) in super::movement_corrections::history(
            &mut tx,
            schema,
            id,
            calculation.expected_generation,
        )
        .await?
        {
            if cutoff.is_some_and(|cutoff| {
                correction.before.order.time > cutoff
                    && correction
                        .after
                        .as_ref()
                        .is_none_or(|after| after.order.time > cutoff)
            }) {
                continue;
            }
            super::explanations::load(
                &mut tx,
                schema,
                id,
                context.role,
                std::slice::from_ref(&correction.before),
                None,
            )
            .await?;
            result.corrections.push(contract::movement_revision(
                operation,
                revision,
                &reason,
                &correction,
            ));
        }
        let evidence =
            super::explanations::load(&mut tx, schema, id, context.role, &events, None).await?;
        result.movements = contract::movements(&events, &replay);
        for movement in &mut result.movements {
            movement.evidence = evidence
                .get(&EventId(contract::id(&movement.event_id)?))
                .cloned();
            if !movement.accepted_cost_revision_id.is_empty() {
                let revision = contract::id(&movement.accepted_cost_revision_id)?;
                movement.cost_revision_reason = calculation
                    .snapshot
                    .inputs()
                    .cost_revisions()
                    .iter()
                    .find(|cost| cost.id == revision)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::DataLoss, "server-752cddd833b1")
                    })?
                    .reason
                    .clone();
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
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    schema: i64,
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
            postings.push(
                accounting::capture_document_posting(tx, context.profile_name, schema, table, *row)
                    .await?,
            );
        }
        documents.push((table, rows));
    }
    let targets: Vec<String> = sqlx::query_scalar(
        "SELECT ledger_name FROM inventory_quantity_targets WHERE schema_id = $1 ORDER BY id",
    )
    .bind(schema)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut quantities = Vec::new();
    for name in targets {
        let entry = crate::quantity_ledger::ledger::read_current_quantity_in_transaction(
            tx,
            context.profile_name,
            &name,
        )
        .await?;
        quantities.push((
            name,
            entry.map(|entry| (entry.id, entry.balance.to_string(), entry.unit)),
        ));
    }
    let bindings: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT id, row_revision FROM inventory_bindings WHERE schema_id = $1 ORDER BY id",
    )
    .bind(schema)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let settings = Settings::load(&mut **tx, schema).await?;
    let accounting_revisions = if settings.accounting_enabled {
        let selected = crate::capabilities::for_schema_on(&mut **tx, schema).await?;
        match selected.inventory_accounting_provider()? {
            Some(provider) => {
                provider.authorize_inventory_accounting_read(context.role, context.profile_name)?;
                provider.inventory_accounting_revisions(tx, schema).await?
            }
            None => Vec::new(),
        }
    } else {
        Vec::new()
    };
    Ok(
        serde_json::json!({ "accounting_revisions": accounting_revisions, "documents": documents, "quantities": quantities, "postings": postings, "bindings": bindings,
        "settings": settings.snapshot() }),
    )
}

async fn refresh_status(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    schema: i64,
) -> Result<(api::RefreshState, Vec<api::RefreshWarning>), Status> {
    let saved: Option<(Option<serde_json::Value>, Option<WarningReason>, serde_json::Value)> = sqlx::query_as(
        "SELECT refresh_snapshot, refresh_reason, refresh_records FROM inventory_settings WHERE schema_id = $1 AND deleted = FALSE",
    ).bind(schema).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some((snapshot, warning, records)) = saved else {
        return Ok((api::RefreshState::Incomplete, Vec::new()));
    };
    let state = if snapshot.is_some() {
        api::RefreshState::Stale
    } else {
        api::RefreshState::Incomplete
    };
    if let Some(reason) = warning {
        let targets: Vec<WarningTarget> =
            serde_json::from_value(records).map_err(crate::error::internal)?;
        let records = warning_targets(tx, context.role, &targets).await?;
        return Ok((state, vec![visible_warning(reason, records)]));
    }
    let mut read = tx.begin().await.map_err(crate::error::internal)?;
    let current = erp_snapshot(&mut read, context, schema).await;
    if current.is_ok() {
        read.commit().await.map_err(crate::error::internal)?;
    } else {
        read.rollback().await.map_err(crate::error::internal)?;
    }
    match current {
        Ok(current) if snapshot.as_ref() == Some(&current) => {
            Ok((api::RefreshState::Current, Vec::new()))
        }
        _ => Ok((
            state,
            vec![api::RefreshWarning {
                problem: crate::i18n::text("server-e9c87012f7b0").into(),
                correction: crate::i18n::text("server-04f757e661c4").into(),
                records: Vec::new(),
            }],
        )),
    }
}

pub(super) async fn refresh(
    pool: &PgPool,
    context: &OperationContext<'_>,
) -> Result<api::Workspace, Status> {
    operations::authorize(pool, context, Some(OperationKind::CorrectMovements)).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    let schema = operations::scope(&mut tx, context.profile_name).await?;
    let mut attempt = tx.begin().await.map_err(crate::error::internal)?;
    let result = async {
        let settings_targets = super::documents::settings_targets(&mut attempt, schema).await?;
        Settings::load_attributed(&mut *attempt, schema).await
            .map_err(|mut error| { error.targets = settings_targets; error })?;
        super::documents::refresh_sources(&mut attempt, context, schema).await?;
        let pools: Vec<(i64, Option<i64>)> = sqlx::query_as("SELECT id, active_calculation_id FROM inventory_pools WHERE schema_id = $1 ORDER BY id")
            .bind(schema).fetch_all(&mut *attempt).await.map_err(crate::error::internal)?;
        for (pool_id, calculation_id) in pools {
            let calculation_id = calculation_id.ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-6e3483d463a9", &[("v0", format!("{}", pool_id))]))?;
            let calculation = calculation::load(&mut *attempt, schema, pool_id, calculation_id).await?;
            let result = calculation.snapshot.verify()?;
            for target in quantity_target::load(&mut attempt, schema, pool_id).await? {
                if matches!(target.location, Location::InTransit(_)) { continue; }
                let entry = crate::quantity_ledger::ledger::read_current_quantity_in_transaction(&mut attempt, context.profile_name, &target.ledger_name).await?;
                let actual = entry.as_ref().map_or(rust_decimal::Decimal::ZERO, |entry| entry.balance);
                let expected = result.physical.get(&target.location).copied().unwrap_or_default();
                if actual != expected {
                    let mut targets = quantity_warning_targets(&mut attempt, schema, &target, entry.as_ref().map(|entry| entry.id), &result).await?;
                    targets.dedup();
                    return Err(RefreshFailure {
                        status: crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-3c0a4dbebbbd", &[("v0", format!("{}", actual)), ("v1", format!("{}", expected))]),
                        targets, reason: WarningReason::QuantityMismatch,
                    });
                }
            }
        }
        erp_snapshot(&mut attempt, context, schema).await.map_err(RefreshFailure::from)
    }.await;
    match result {
        Ok(snapshot) => {
            attempt.commit().await.map_err(crate::error::internal)?;
            sqlx::query("UPDATE inventory_settings SET refresh_snapshot = $1, refresh_reason = NULL, refresh_records = '[]', refreshed_at = CURRENT_TIMESTAMP WHERE schema_id = $2 AND deleted = FALSE")
                .bind(snapshot).bind(schema).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
        Err(error) => {
            attempt.rollback().await.map_err(crate::error::internal)?;
            sqlx::query("UPDATE inventory_settings SET refresh_reason = $1, refresh_records = $3 WHERE schema_id = $2 AND deleted = FALSE")
                .bind(error.reason).bind(schema).bind(serde_json::to_value(&error.targets).map_err(crate::error::internal)?).execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
    }
    tx.commit().await.map_err(crate::error::internal)?;
    workspace(pool, context).await
}

pub(super) async fn quantity_warning_targets(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    target: &quantity_target::Target,
    ledger_entry: Option<i64>,
    result: &ReplayResult,
) -> Result<Vec<WarningTarget>, Status> {
    let quantity_record = if let Some(projection) = &target.projection {
        Some(projection.identity.row)
    } else if let Some(row_id) = ledger_entry {
        let table_id: Option<i64> = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = 'quantity_ledger' AND deleted = FALSE")
            .bind(schema).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        table_id.map(|table_id| RecordIdentity { table_id, row_id })
    } else {
        None
    };
    let mut targets = vec![WarningTarget {
        record: quantity_record,
        role: WarningRole::QuantityRecord,
    }];
    for (event, effects) in &result.quantity_effects {
        if effects
            .get(&target.location)
            .is_some_and(|quantity| !quantity.is_zero())
        {
            for evidence in
                super::documents::event_targets(tx, schema, *event, WarningRole::SupportingEvidence)
                    .await?
            {
                if !targets.contains(&evidence) {
                    targets.push(evidence);
                }
            }
        }
    }
    Ok(targets)
}

pub(super) fn visible_warning(
    reason: WarningReason,
    records: Vec<api::WarningTarget>,
) -> api::RefreshWarning {
    api::RefreshWarning {
        problem: reason.description().into(),
        correction: reason.correction().into(),
        records,
    }
}

pub(super) async fn warning_targets(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    targets: &[WarningTarget],
) -> Result<Vec<api::WarningTarget>, Status> {
    let mut result = Vec::new();
    for target in targets {
        let target_role = match target.role {
            WarningRole::FailedDocument => api::WarningTargetRole::FailedDocument,
            WarningRole::QuantityRecord => api::WarningTargetRole::QuantityRecord,
            WarningRole::SupportingEvidence => api::WarningTargetRole::SupportingEvidence,
            WarningRole::Configuration => api::WarningTargetRole::Configuration,
        } as i32;
        let Some(identity) = target.record else {
            result.push(api::WarningTarget {
                role: target_role,
                availability: api::WarningTargetAvailability::NoRecord as i32,
                record: None,
            });
            continue;
        };
        let mut read = tx.begin().await.map_err(crate::error::internal)?;
        let resolved = async {
            rbac::authorize_catalogue_read_on(&mut *read, role, identity.table_id).await?;
            let (profile_name, name): (String, String) = sqlx::query_as(
                "SELECT profile.name, definition.table_name FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
                 WHERE definition.id = $1 AND definition.deleted = FALSE",
            ).bind(identity.table_id).fetch_optional(&mut *read).await.map_err(crate::error::internal)?
                .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-eded6db5bcb7"))?;
            let (deleted, revision) = if name == "quantity_ledger" {
                if !crate::quantity_ledger::ledger::contains_record_in_transaction(&mut read, &profile_name, identity.row_id).await? {
                    return Err(crate::i18n::status(tonic::Code::NotFound, "server-632af7ab3a4d"));
                }
                (false, 0)
            } else if name == tables::POOLS {
                let source = table_source::load(&mut *read, identity.table_id).await?;
                let exists: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 FROM {} WHERE id = $1 AND {})", source.physical_relation(), source.scope_predicate(),
                ))).bind(identity.row_id).fetch_one(&mut *read).await.map_err(crate::error::internal)?;
                if !exists { return Err(crate::i18n::status(tonic::Code::NotFound, "server-31b342f0a7b0")); }
                (false, 0)
            } else {
                let row = crate::tables_data::read_source_record(&mut *read, identity.table_id, identity.row_id, &[]).await?;
                (row.deleted, row.revision)
            };
            Ok::<_, Status>(api::WarningTarget { role: target_role,
                availability: if deleted { api::WarningTargetAvailability::Deleted } else { api::WarningTargetAvailability::Available } as i32,
                record: Some(api::SourceRecord { table: Some(api::TableReference { id: identity.table_id.to_string(), profile_name, name }),
                    row_id: identity.row_id.to_string(), accepted_revision: revision.to_string() }),
            })
        }.await;
        match resolved {
            Ok(target) => {
                read.commit().await.map_err(crate::error::internal)?;
                result.push(target);
            }
            Err(error) => {
                read.rollback().await.map_err(crate::error::internal)?;
                let availability = if matches!(
                    error.code(),
                    tonic::Code::PermissionDenied | tonic::Code::Unauthenticated
                ) {
                    api::WarningTargetAvailability::Inaccessible
                } else {
                    api::WarningTargetAvailability::Unavailable
                };
                result.push(api::WarningTarget {
                    role: target_role,
                    availability: availability as i32,
                    record: None,
                });
            }
        }
    }
    Ok(result)
}
