use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::catalog::shared::{table_resolution, table_source};
use crate::column_types::money::require_iso_currency_code;

use super::calculation::{self, Dependencies, Operation};
use super::configuration::{self, Settings};
use super::model::*;
use super::operation_model::*;
use super::snapshot::{Inputs, Snapshot, fingerprint};
use super::{accounting, quantity, tables};

const FORMAT_VERSION: u32 = 1;

pub(super) async fn authorize(
    pool: &PgPool,
    context: &OperationContext<'_>,
    kind: Option<OperationKind>,
) -> Result<(), Status> {
    let mut connection = pool.acquire().await.map_err(crate::error::internal)?;
    authorize_on(&mut connection, context, kind).await
}

async fn authorize_on(
    connection: &mut PgConnection,
    context: &OperationContext<'_>,
    kind: Option<OperationKind>,
) -> Result<(), Status> {
    let role: Option<String> = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(context.actor_id).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    if role.as_deref() != Some(context.role) {
        return Err(Status::permission_denied("Inventory actor role changed; refresh authentication"));
    }
    let mut permissions = vec![(tables::CALCULATIONS, action::READ)];
    if let Some(kind) = kind {
        permissions.push((tables::OPERATIONS, action::INSERT));
        if kind == OperationKind::CorrectMovements { permissions.push((tables::MOVEMENT_REVISIONS, action::INSERT)); }
        permissions.push((if kind == OperationKind::AcceptCosts { tables::COST_ACCEPTANCES } else { tables::EVENTS }, action::INSERT));
    }
    for (name, action) in permissions {
        let id: i64 = sqlx::query_scalar("SELECT definition.id FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id WHERE profile.name = $1 AND definition.table_name = $2 AND definition.deleted = FALSE")
            .bind(context.profile_name).bind(name).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::not_found("Inventory catalogue is unavailable"))?;
        rbac::authorize_catalogue_on(&mut *connection, context.role, id, action).await?;
    }
    Ok(())
}

pub(super) async fn scope(tx: &mut Transaction<'_, Postgres>, profile: &str) -> Result<i64, Status> {
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        profile,
        "inventory_valuation",
    )
    .await?;
    let schema_id = table_resolution::require_data_scope(&mut **tx, profile).await?;
    configuration::lock(tx, schema_id).await?;
    Ok(schema_id)
}

fn validate_request(request: &mut ManualRequest) -> Result<(), Status> {
    if request.reason.trim().is_empty()
        || request.reason.len() > 2048
        || request.reason.chars().any(char::is_control)
    {
        return Err(Status::invalid_argument(
            "Inventory operations require a printable reason of at most 2048 bytes",
        ));
    }
    if request.pools.is_empty() {
        return Err(Status::invalid_argument(
            "Inventory operation has no affected items",
        ));
    }
    request.pools.sort_by_key(|pool| pool.pool_id);
    let mut pools = BTreeSet::new();
    let mut identities = BTreeSet::new();
    for pool in &request.pools {
        if pool.pool_id <= 0
            || !pools.insert(pool.pool_id)
            || (pool.events.is_empty() && pool.costs.is_empty() && pool.corrections.is_empty())
        {
            return Err(Status::invalid_argument(
                "Inventory operation requires unique valid pools with accepted changes",
            ));
        }
        let valid = match request.kind {
            OperationKind::AdoptPool => false,
            OperationKind::PostMovements => {
                !pool.events.is_empty()
                    && pool.costs.is_empty()
                    && pool
                        .events
                        .iter()
                        .all(|event| !matches!(event.movement, Movement::Opening { .. }))
            }
            OperationKind::Opening => {
                !pool.events.is_empty()
                    && pool.costs.is_empty()
                    && pool
                        .events
                        .iter()
                        .all(|event| matches!(event.movement, Movement::Opening { .. }))
            }
            OperationKind::AcceptCosts => pool.events.is_empty() && !pool.costs.is_empty(),
            OperationKind::CorrectMovements => pool.costs.is_empty(),
        };
        if !valid || (request.kind != OperationKind::CorrectMovements && !pool.corrections.is_empty()) {
            return Err(Status::invalid_argument(
                "Inventory operation kind does not match its movement or cost inputs",
            ));
        }
        let mut receipts = BTreeSet::new();
        for cost in &pool.costs {
            if !receipts.insert(cost.receipt) {
                return Err(Status::invalid_argument(
                    "Combine receipt portions into one accepted cost revision per operation",
                ));
            }
        }
        for correction in &pool.corrections {
            if let MovementChange::AmendReceiptDetails { effective: EffectiveTime::Instant(time), .. } = &correction.change {
                if time.subsec_nanosecond() % 1000 != 0 {
                    return Err(Status::invalid_argument("Inventory timestamp exceeds stored microsecond precision"));
                }
            }
        }
        for event in pool.events.iter().chain(pool.corrections.iter().filter_map(|correction| match &correction.change { MovementChange::Replace { replacement } => Some(replacement), MovementChange::Void | MovementChange::AmendReceiptDetails { .. } => None })) {
            i64::try_from(event.sequence).map_err(|_| {
                Status::out_of_range("Inventory event ordering sequence is too large")
            })?;
            if let EffectiveTime::Instant(time) = event.effective {
                if time.subsec_nanosecond() % 1000 != 0 {
                    return Err(Status::invalid_argument(
                        "Inventory timestamp exceeds stored microsecond precision",
                    ));
                }
            }
            if let Some(identity) = &event.external_identity {
                if identity.trim().is_empty()
                    || identity != identity.trim()
                    || identity.len() > 512
                    || identity.chars().any(char::is_control)
                    || !identities.insert(identity)
                {
                    return Err(Status::invalid_argument(
                        "Imported inventory movements require unique printable external identities of at most 512 bytes",
                    ));
                }
            }
        }
    }
    let cancelled: BTreeSet<_> = request.pools.iter().flat_map(|pool| &pool.corrections)
        .filter(|correction| matches!(correction.change, MovementChange::Void)).map(|correction| correction.event).collect();
    let mut replacements = BTreeSet::new();
    for event in request.pools.iter().flat_map(|pool| &pool.events) {
        if let Some(original) = event.replaces {
            if request.kind != OperationKind::CorrectMovements || !cancelled.contains(&original) || !replacements.insert(original) {
                return Err(Status::invalid_argument("A replacement item requires one cancelled original movement in the same correction"));
            }
        } else if request.kind == OperationKind::CorrectMovements {
            return Err(Status::invalid_argument("New movements in a correction must identify the cancelled movement they replace"));
        }
    }
    if request.kind == OperationKind::CorrectMovements && request.pools.iter().all(|pool| pool.corrections.is_empty()) {
        return Err(Status::invalid_argument("Choose at least one posted movement to correct"));
    }
    Ok(())
}

async fn load_pool(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    pool_id: i64,
    role: &str,
) -> Result<(Pool, Option<i64>), Status> {
    let settings = Settings::load(&mut **tx, schema_id).await?;
    let row = sqlx::query(
        "SELECT item_table_id, item_row_id, base_unit, currency, active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2 FOR UPDATE",
    ).bind(schema_id).bind(pool_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory pool not found in this profile"))?;
    let item = RecordIdentity {
        table_id: row
            .try_get("item_table_id")
            .map_err(crate::error::internal)?,
        row_id: row.try_get("item_row_id").map_err(crate::error::internal)?,
    };
    rbac::authorize_catalogue_read_on(&mut **tx, role, item.table_id).await?;
    let source = table_source::load(&mut **tx, item.table_id).await?;
    if source.schema_id != schema_id && source.schema != table_resolution::GLOBAL_SCHEMA_NAME {
        return Err(Status::data_loss(
            "Inventory item directory belongs to another profile",
        ));
    }
    let exists: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND {} AND deleted = FALSE FOR SHARE NOWAIT",
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(item.row_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(lock_error)?;
    if exists.is_none() {
        return Err(Status::failed_precondition(
            "Inventory item row is no longer available",
        ));
    }
    for target in super::quantity_target::load(tx, schema_id, pool_id).await? {
        if let Location::Site(location) = target.location {
            rbac::authorize_catalogue_read_on(&mut **tx, role, location.table_id).await?;
            let source = table_source::load(&mut **tx, location.table_id).await?;
            if source.schema_id != schema_id { return Err(Status::data_loss("Stock location belongs to another profile")); }
            let exists: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE id = $1 AND {} AND deleted = FALSE FOR SHARE NOWAIT", source.physical_relation(), source.scope_predicate()
            ))).bind(location.row_id).fetch_optional(&mut **tx).await.map_err(lock_error)?;
            if exists.is_none() { return Err(Status::failed_precondition("A configured stock location is no longer available")); }
        }
    }
    let currency: String = row.try_get("currency").map_err(crate::error::internal)?;
    if currency != settings.currency {
        return Err(Status::data_loss(
            "Inventory pool currency differs from profile policy",
        ));
    }
    Ok((
        Pool {
            profile_id: schema_id,
            item,
            unit: row.try_get("base_unit").map_err(crate::error::internal)?,
            currency: require_iso_currency_code(&currency).map_err(Status::data_loss)?,
            cutover: settings.cutover,
        },
        row.try_get("active_calculation_id")
            .map_err(crate::error::internal)?,
    ))
}

pub(super) fn lock_error(error: sqlx::Error) -> Status {
    if error
        .as_database_error()
        .is_some_and(|error| error.code().as_deref() == Some("55P03"))
    {
        Status::aborted("An inventory dependency is being edited; retry the operation")
    } else {
        crate::error::internal(error)
    }
}

fn preview(id: i64, state: &str, prepared: Value) -> Result<Preview, Status> {
    let prepared: PreparedOperation = serde_json::from_value(prepared).map_err(|error| {
        Status::data_loss(format!("Invalid prepared inventory operation: {error}"))
    })?;
    if prepared.format_version != FORMAT_VERSION {
        return Err(Status::failed_precondition(
            "Unsupported prepared inventory operation format",
        ));
    }
    let fingerprint =
        fingerprint(&serde_json::to_value(&prepared).map_err(crate::error::internal)?)?;
    Ok(Preview {
        operation_id: id,
        fingerprint,
        state: OperationState::parse(state)?,
        prepared,
    })
}

async fn authorize_preview(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    role: &str,
    preview: &Preview,
) -> Result<(), Status> {
    for plan in &preview.prepared.pools {
        let calculation = calculation::load(&mut **tx, schema_id, plan.pool_id, plan.calculation_id).await?;
        super::explanations::load(tx, schema_id, plan.pool_id, role, calculation.snapshot.inputs().events(),
            Some((&plan.events, preview.operation_id, &preview.prepared.reason))).await?;
        for correction in plan.corrections.iter().flatten() {
            super::movement_corrections::source(tx, schema_id, correction.before.id, role).await?;
        }
        if !plan.accounting.is_empty() {
            let profile: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
                .bind(schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            rbac::authorize_journal_for_role(role, &profile, action::READ)?;
        }
        let item_table_id: i64 = sqlx::query_scalar(
            "SELECT item_table_id FROM inventory_pools WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema_id)
        .bind(plan.pool_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::data_loss("Prepared inventory pool is missing from its profile"))?;
        rbac::authorize_catalogue_read_on(&mut **tx, role, item_table_id).await?;
    }
    Ok(())
}

pub(super) async fn prepare(
    pool: &PgPool,
    context: &OperationContext<'_>,
    request_key: Uuid,
    request: ManualRequest,
) -> Result<Preview, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let result = prepare_on(&mut tx, context, request_key, request, &BTreeMap::new()).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn prepare_on(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    request_key: Uuid,
    mut request: ManualRequest,
    sources: &BTreeMap<String, super::documents::SourceEvidence>,
) -> Result<Preview, Status> {
    validate_request(&mut request)?;
    if request_key.is_nil() {
        return Err(Status::invalid_argument(
            "Inventory preparation requires a request idempotency key",
        ));
    }
    authorize_on(&mut **tx, context, Some(request.kind)).await?;
    let request_fingerprint =
        fingerprint(&json!({ "request": request, "sources": sources }))?;
    let schema_id = scope(tx, context.profile_name).await?;
    let existing = sqlx::query(
        "SELECT id, request_fingerprint, state, prepared FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND request_key = $3 FOR UPDATE",
    ).bind(schema_id).bind(context.actor_id).bind(request_key).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(existing) = existing {
        if existing
            .try_get::<String, _>("request_fingerprint")
            .map_err(crate::error::internal)?
            != request_fingerprint
        {
            return Err(Status::already_exists(
                "This inventory request key was already used with different inputs",
            ));
        }
        let prepared: Option<Value> = existing
            .try_get("prepared")
            .map_err(crate::error::internal)?;
        let result = preview(
            existing.try_get("id").map_err(crate::error::internal)?,
            &existing
                .try_get::<String, _>("state")
                .map_err(crate::error::internal)?,
            prepared.ok_or_else(|| {
                Status::failed_precondition("Inventory operation preparation has not completed")
            })?,
        )?;
        authorize_preview(tx, schema_id, context.role, &result).await?;
        return Ok(result);
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO inventory_operations (schema_id, actor_id, request_key, request_fingerprint, operation_kind, reason, state, result)
         VALUES ($1, $2, $3, $4, $5, $6, 'preparing', '{}') RETURNING id",
    ).bind(schema_id).bind(context.actor_id).bind(request_key).bind(request_fingerprint).bind(request.kind.storage()).bind(&request.reason)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let operation = Operation {
        schema_id,
        actor_id: context.actor_id,
        id,
    };
    let mut prepared = PreparedOperation {
        format_version: FORMAT_VERSION,
        kind: request.kind,
        reason: request.reason,
        pools: Vec::new(),
        accounting: request.accounting,
    };
    for change in request.pools {
        let (setup, active) = load_pool(tx, schema_id, change.pool_id, context.role).await?;
        let (mut events, mut costs) = match active {
            Some(active) => {
                let calculation =
                    calculation::load(tx, schema_id, change.pool_id, active).await?;
                if calculation.state != CalculationState::Active {
                    return Err(Status::data_loss(
                        "Inventory pool has no coherent active calculation",
                    ));
                }
                calculation.snapshot.verify()?;
                (
                    calculation.snapshot.inputs().events().to_vec(),
                    calculation.snapshot.inputs().cost_revisions().to_vec(),
                )
            }
            None => (Vec::new(), Vec::new()),
        };
        let mut corrections = super::movement_corrections::revise(active, &mut events, &mut costs, &change.corrections)?;
        for (correction, draft) in corrections.iter_mut().zip(&change.corrections) {
            let (source, date) = super::movement_corrections::source(tx, schema_id, correction.before.id, context.role).await?;
            correction.source = sources.get(&format!("correction:{}", correction.before.id.0)).cloned().or(source);
            correction.accounting_date = match &draft.change {
                MovementChange::Replace { replacement } => replacement.accounting_date,
                MovementChange::AmendReceiptDetails { accounting_date, .. } => *accounting_date,
                MovementChange::Void => date,
            };
        }
        let mut accepted_events = Vec::new();
        let mut accepted_costs = Vec::new();
        for draft in change.events {
            if let Some(identity) = &draft.external_identity {
                let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_events WHERE schema_id = $1 AND external_identity = $2)")
                    .bind(schema_id).bind(identity).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
                if duplicate {
                    return Err(Status::already_exists(
                        "This external inventory movement was already accepted",
                    ));
                }
            }
            let id: i64 = sqlx::query_scalar(
                "SELECT nextval(pg_get_serial_sequence('inventory_events', 'id'))",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            let replacement_source = if let Some(original) = draft.replaces {
                super::movement_corrections::source(tx, schema_id, original, context.role).await?.0
            } else { None };
            let mut movement = draft.movement;
            if let Movement::Opening {
                acquisition_order, ..
            } = &mut movement
            {
                acquisition_order.event = EventId(id);
            }
            let event = Event {
                id: EventId(id),
                order: EffectiveOrder {
                    time: draft.effective,
                    sequence: draft.sequence,
                    event: EventId(id),
                },
                movement,
            };
            events.push(event.clone());
            accepted_events.push(PreparedEvent {
                replaces: draft.replaces,
                source: replacement_source.or_else(|| draft.external_identity.as_ref().and_then(|key| sources.get(key)).cloned()),
                event,
                external_identity: draft.external_identity,
                accounting_date: draft.accounting_date,
            });
        }
        for draft in change.costs {
            let id: i64 = sqlx::query_scalar(
                "SELECT nextval(pg_get_serial_sequence('inventory_cost_acceptances', 'id'))",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            let revision = ReceiptCostRevision {
                id,
                receipt: draft.receipt,
                previous_revision: draft.previous_revision,
                portions: draft.portions,
                reason: draft.reason,
                mode: draft.mode,
            };
            costs.push(revision.clone());
            accepted_costs.push(revision);
        }
        let (snapshot, _) = Snapshot::calculate(Inputs::new(setup, events, costs)).map_err(|error| {
            if corrections.is_empty() { error } else { Status::failed_precondition(format!("Correction cannot be applied: {}. Include any dependent mistaken movements in the same correction; actual returns keep their real date.", error.message())) }
        })?;
        let targets = super::quantity_target::load(tx, schema_id, change.pool_id).await?;
        for prepared in &accepted_events {
            if let Movement::Dispatch { from, to, .. } = prepared.event.movement {
                let source = targets.iter().find(|target| target.location == from)
                    .ok_or_else(|| Status::failed_precondition("Set up the dispatch stock location before posting"))?;
                if !targets.iter().any(|target| target.location == to) {
                    return Err(Status::failed_precondition("Set up the destination stock location before posting"));
                }
                super::quantity_target::adopt(tx, operation, super::quantity_target::Adoption {
                    pool_id: change.pool_id, location: Location::InTransit(prepared.event.id),
                    target: super::quantity_target::TargetSpec::Ledger { name: format!("inventory:{}:transit:{}", change.pool_id, prepared.event.id.0), quantity_type: source.quantity_type },
                    mode: OpeningMode::CreateQuantity, expected_quantity: Decimal::ZERO,
                }).await?;
            }
        }
        let quantity_target_ids = sqlx::query_scalar("SELECT id FROM inventory_quantity_targets WHERE schema_id = $1 AND pool_id = $2 ORDER BY id")
            .bind(schema_id).bind(change.pool_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        let mut dependency_events = accepted_events.clone();
        dependency_events.extend(correction_events(&corrections));
        let mut dependencies = Dependencies {
            sources: super::documents::source_dependencies(&dependency_events),
            bindings: super::documents::binding_dependencies(&dependency_events),
            quantity_target_ids,
        };
        if request.kind == OperationKind::CorrectMovements && sources.is_empty() {
            dependencies.bindings.clear();
            for dependency in &mut dependencies.sources {
                let source = table_source::load(&mut **tx, dependency.source.table_id).await?;
                dependency.revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT row_revision FROM {} WHERE id = $1 AND {} AND deleted = FALSE",
                    source.physical_relation(), source.scope_predicate()
                ))).bind(dependency.source.row_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            }
        }
        let calculation = calculation::stage(
            tx,
            operation,
            change.pool_id,
            snapshot,
            dependencies,
        )
        .await?;
        let mut accounting_events = accepted_events.clone();
        accounting_events.extend(correction_events(&corrections));
        let obligations = accounting::prepare(tx, context, &calculation, &accounting_events, prepared.accounting.as_ref(), None).await?;
        prepared.pools.push(PreparedPool {
            pool_id: change.pool_id,
            calculation_id: calculation.id,
            dependency_fingerprint: calculation.dependency_fingerprint,
            events: accepted_events,
            costs: accepted_costs,
            accounting: obligations,
            corrections: Some(corrections),
        });
    }
    let value = serde_json::to_value(&prepared).map_err(crate::error::internal)?;
    sqlx::query("UPDATE inventory_operations SET state = 'ready', prepared = $1 WHERE schema_id = $2 AND id = $3")
        .bind(&value).bind(schema_id).bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    let result = preview(id, "ready", value)?;
    authorize_preview(tx, schema_id, context.role, &result).await?;
    Ok(result)
}

pub(super) async fn get_preview(
    pool: &PgPool,
    context: &OperationContext<'_>,
    operation_id: i64,
) -> Result<Preview, Status> {
    authorize(pool, context, None).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = scope(&mut tx, context.profile_name).await?;
    let row = sqlx::query("SELECT state, prepared FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND id = $3")
        .bind(schema_id).bind(context.actor_id).bind(operation_id).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory operation not found for this actor and profile"))?;
    let prepared: Option<Value> = row.try_get("prepared").map_err(crate::error::internal)?;
    let result = preview(
        operation_id,
        &row.try_get::<String, _>("state")
            .map_err(crate::error::internal)?,
        prepared.ok_or_else(|| {
            Status::failed_precondition("Inventory preparation has not completed")
        })?,
    )?;
    authorize_preview(&mut tx, schema_id, context.role, &result).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

fn movement_metadata(
    movement: &Movement,
) -> Result<(&'static str, Decimal, Option<EventId>), Status> {
    Ok(match movement {
        Movement::Receipt { portions, .. } | Movement::Opening { portions, .. } => (
            if matches!(movement, Movement::Opening { .. }) {
                "opening"
            } else {
                "receipt"
            },
            portions.iter().try_fold(Decimal::ZERO, |total, portion| {
                super::allocation::add(total, portion.quantity)
            })?,
            None,
        ),
        Movement::Issue { quantity, kind, .. } => (
            match kind {
                OutgoingKind::Delivery => "delivery",
                OutgoingKind::Scrap => "scrap",
                _ => {
                    return Err(Status::invalid_argument(
                        "Invalid direct outgoing operation kind",
                    ));
                }
            },
            *quantity,
            None,
        ),
        Movement::CustomerReturn {
            quantity, issue, ..
        } => ("customer_return", *quantity, Some(*issue)),
        Movement::SupplierReturn {
            quantity, receipt, ..
        } => ("supplier_return", *quantity, Some(*receipt)),
        Movement::Transfer { quantity, .. } => ("transfer", *quantity, None),
        Movement::Dispatch { quantity, .. } => ("dispatch", *quantity, None),
        Movement::Arrival { quantity, dispatch } => ("arrival", *quantity, Some(*dispatch)),
        Movement::StockCount { counted, .. } => ("stock_count", *counted, None),
        Movement::ValueAdjustment { adjustment, .. } => (
            "value_adjustment",
            Decimal::ZERO,
            match adjustment {
                ValueAdjustment::ReverseWriteDown { original, .. } => Some(*original),
                _ => None,
            },
        ),
    })
}

pub(super) async fn cancel(pool: &PgPool, context: &OperationContext<'_>, operation_id: i64, reason: &str) -> Result<(), Status> {
    if reason.trim().is_empty() || reason.len() > 2048 || reason.chars().any(char::is_control) {
        return Err(Status::invalid_argument("Cancelling an inventory preview requires a printable reason of at most 2048 bytes"));
    }
    let preview = get_preview(pool, context, operation_id).await?;
    authorize(pool, context, Some(preview.prepared.kind)).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = scope(&mut tx, context.profile_name).await?;
    let state: String = sqlx::query_scalar("SELECT state FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND id = $3 FOR UPDATE")
        .bind(schema_id).bind(context.actor_id).bind(operation_id).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    match OperationState::parse(&state)? {
        OperationState::Cancelled => { tx.commit().await.map_err(crate::error::internal)?; return Ok(()); }
        OperationState::Ready => {}
        _ => return Err(Status::failed_precondition("Only an unapplied inventory preview can be cancelled; posted movements require an explicit correction")),
    }
    if Settings::load(&mut tx, schema_id).await?.accounting_enabled {
        crate::modules::accounting::inventory::coordinate_inventory_accounting(&mut tx, schema_id).await?;
    }
    sqlx::query("UPDATE inventory_calculations SET state = 'failed', failure = $1 WHERE schema_id = $2 AND operation_id = $3 AND state = 'ready'")
        .bind(json!({ "reason": reason, "cancelled_by": context.actor_id })).bind(schema_id).bind(operation_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
    sqlx::query("UPDATE inventory_operations SET state = 'cancelled', result = $1 WHERE schema_id = $2 AND id = $3")
        .bind(json!({ "reason": reason, "cancelled_by": context.actor_id })).bind(schema_id).bind(operation_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(())
}

async fn persist(
    tx: &mut Transaction<'_, Postgres>,
    operation: Operation,
    plan: &PreparedPool,
    calculation: &calculation::Calculation,
    reason: &str,
) -> Result<(), Status> {
    let setup = calculation.snapshot.inputs().pool();
    for prepared in &plan.events {
        let event = &prepared.event;
        let (kind, quantity, original) = movement_metadata(&event.movement)?;
        if let Some(identity) = &prepared.external_identity {
            let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_events WHERE schema_id = $1 AND external_identity = $2)")
                .bind(operation.schema_id).bind(identity).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if duplicate {
                return Err(Status::already_exists(
                    "This external inventory movement was accepted after preview; refresh the operation",
                ));
            }
        }
        let (date, instant) = match event.order.time {
            EffectiveTime::Date(date) => (Some(jiff_sqlx::Date::from(date)), None),
            EffectiveTime::Instant(instant) => (None, Some(jiff_sqlx::Timestamp::from(instant))),
        };
        sqlx::query(
            "INSERT INTO inventory_events (id, schema_id, pool_id, operation_id, external_identity, effective_date, effective_instant,
                 effective_sequence, kind, quantity, original_event_id, payload, source_snapshot, actor_id, binding_id, source_table_id, source_row_id, source_revision)
             OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
        ).bind(event.id.0).bind(operation.schema_id).bind(plan.pool_id).bind(operation.id).bind(&prepared.external_identity).bind(date).bind(instant)
            .bind(i64::try_from(event.order.sequence).map_err(|_| Status::out_of_range("Inventory sequence overflow"))?).bind(kind).bind(quantity).bind(original.map(|event| event.0))
            .bind(serde_json::to_value(event).map_err(crate::error::internal)?)
            .bind(json!({ "source": prepared.source, "reason": reason, "base_unit": setup.unit, "valuation_currency": setup.currency.iso_alpha_code, "accounting_date": prepared.accounting_date, "replaces_event_id": prepared.replaces }))
            .bind(operation.actor_id)
            .bind(prepared.source.as_ref().map(|source| source.binding.binding_id))
            .bind(prepared.source.as_ref().map(|source| source.line.source.table_id))
            .bind(prepared.source.as_ref().map(|source| source.line.source.row_id))
            .bind(prepared.source.as_ref().map(|source| source.line.revision))
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    super::movement_corrections::persist(tx, operation, plan, reason).await?;
    for cost in &plan.costs {
        sqlx::query(
            "INSERT INTO inventory_cost_acceptances (id, schema_id, pool_id, operation_id, receipt_event_id, previous_acceptance_id, reason, payload, actor_id)
             OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        ).bind(cost.id).bind(operation.schema_id).bind(plan.pool_id).bind(operation.id).bind(cost.receipt.0).bind(cost.previous_revision).bind(&cost.reason)
            .bind(serde_json::to_value(cost).map_err(crate::error::internal)?).bind(operation.actor_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(super) async fn apply(
    pool: &PgPool,
    context: &OperationContext<'_>,
    operation_id: i64,
    accepted_fingerprint: &str,
) -> Result<AppliedOperation, Status> {
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let result = apply_on(&mut tx, context, operation_id, accepted_fingerprint).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn apply_on(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    operation_id: i64,
    accepted_fingerprint: &str,
) -> Result<AppliedOperation, Status> {
    let schema_id = scope(tx, context.profile_name).await?;
    let row = sqlx::query("SELECT state, prepared, result FROM inventory_operations WHERE schema_id = $1 AND actor_id = $2 AND id = $3 FOR UPDATE")
        .bind(schema_id).bind(context.actor_id).bind(operation_id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory operation not found for this actor and profile"))?;
    let prepared: Option<Value> = row.try_get("prepared").map_err(crate::error::internal)?;
    let preview = preview(
        operation_id,
        &row.try_get::<String, _>("state")
            .map_err(crate::error::internal)?,
        prepared.ok_or_else(|| {
            Status::failed_precondition("Inventory preparation has not completed")
        })?,
    )?;
    authorize_on(&mut **tx, context, Some(preview.prepared.kind)).await?;
    authorize_preview(tx, schema_id, context.role, &preview).await?;
    if preview.fingerprint != accepted_fingerprint {
        return Err(Status::failed_precondition(
            "The accepted inventory preview does not match; refresh before applying",
        ));
    }
    if preview.state == OperationState::Applied {
        let result: AppliedOperation =
            serde_json::from_value(row.try_get("result").map_err(crate::error::internal)?)
                .map_err(crate::error::internal)?;
        if result.operation_id != operation_id {
            return Err(Status::data_loss(
                "Inventory operation result has inconsistent identity",
            ));
        }
        return Ok(result);
    }
    if preview.state != OperationState::Ready {
        return Err(Status::failed_precondition(
            "Inventory operation is not ready to apply",
        ));
    }
    let operation = Operation {
        schema_id,
        actor_id: context.actor_id,
        id: operation_id,
    };
    let mut calculations = Vec::new();
    for plan in &preview.prepared.pools {
        load_pool(tx, schema_id, plan.pool_id, context.role).await?;
        let calculation =
            calculation::load(tx, schema_id, plan.pool_id, plan.calculation_id).await?;
        if calculation.operation_id != operation_id
            || calculation.dependency_fingerprint != plan.dependency_fingerprint
        {
            return Err(Status::data_loss(
                "Inventory operation does not match its retained calculation",
            ));
        }
        calculation::check_preview_current(tx, &calculation).await?;
        let mut accounting_events = plan.events.clone();
        accounting_events.extend(correction_events(plan.corrections.as_deref().unwrap_or_default()));
        accounting::prepare(tx, context, &calculation, &accounting_events, preview.prepared.accounting.as_ref(), Some(&plan.accounting)).await?;
        calculations.push(calculation);
    }
    for (plan, calculation) in preview.prepared.pools.iter().zip(&calculations) {
        persist(
            tx,
            operation,
            plan,
            calculation,
            &preview.prepared.reason,
        )
        .await?;
    }
    for calculation in &calculations {
        quantity::apply(tx, operation, calculation).await?;
    }
    for (plan, calculation) in preview.prepared.pools.iter().zip(&calculations) {
        accounting::apply(tx, context, calculation, &plan.accounting, preview.prepared.accounting.as_ref()).await?;
    }
    let mut result = AppliedOperation {
        operation_id,
        pools: Vec::new(),
    };
    for calculation in &calculations {
        let generation = calculation
            .expected_generation
            .checked_add(1)
            .ok_or_else(|| Status::out_of_range("Inventory pool generation overflow"))?;
        if let Some(previous) = calculation.previous_id {
            let affected = sqlx::query("UPDATE inventory_calculations SET state = 'superseded' WHERE schema_id = $1 AND pool_id = $2 AND id = $3 AND state = 'active'")
                .bind(schema_id).bind(calculation.pool_id).bind(previous).execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
            if affected != 1 {
                return Err(Status::aborted(
                    "Previous inventory calculation changed during activation",
                ));
            }
        }
        let affected = sqlx::query("UPDATE inventory_pools SET active_calculation_id = $1, generation = $2 WHERE schema_id = $3 AND id = $4 AND generation = $5 AND active_calculation_id IS NOT DISTINCT FROM $6")
            .bind(calculation.id).bind(generation).bind(schema_id).bind(calculation.pool_id).bind(calculation.expected_generation).bind(calculation.previous_id)
            .execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
        if affected != 1 {
            return Err(Status::aborted("Inventory pool changed during activation"));
        }
        let affected = sqlx::query("UPDATE inventory_calculations SET state = 'active', activated_at = now() WHERE schema_id = $1 AND id = $2 AND state = 'ready'")
            .bind(schema_id).bind(calculation.id).execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
        if affected != 1 {
            return Err(Status::aborted(
                "Inventory calculation changed during activation",
            ));
        }
        result.pools.push(AppliedPool {
            pool_id: calculation.pool_id,
            calculation_id: calculation.id,
            generation,
        });
    }
    sqlx::query("UPDATE inventory_operations SET state = 'applied', applied_at = now(), result = $1 WHERE schema_id = $2 AND id = $3")
        .bind(serde_json::to_value(&result).map_err(crate::error::internal)?).bind(schema_id).bind(operation_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(result)
}

fn correction_events(corrections: &[PreparedCorrection]) -> impl Iterator<Item = PreparedEvent> + '_ {
    corrections.iter().map(|correction| PreparedEvent {
        replaces: None,
        event: correction.after.as_ref().unwrap_or(&correction.before).clone(),
        external_identity: None, accounting_date: correction.accounting_date, source: correction.source.clone(),
    })
}
