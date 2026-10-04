use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) use super::accounting::BusinessDate;
pub(crate) use super::accounting_effects::EffectKind;
pub(crate) use super::configuration_model::RecognitionTrigger;
pub(crate) use super::model::RecordIdentity;
pub(crate) use super::snapshot_codec::money;

pub(crate) struct Settings {
    pub schema_id: i64,
    pub currency: String,
}

impl Settings {
    pub(crate) async fn load(
        connection: &mut sqlx::PgConnection,
        schema_id: i64,
    ) -> Result<Self, Status> {
        let settings = super::configuration::Settings::load(connection, schema_id).await?;
        Ok(Self {
            schema_id,
            currency: settings.currency,
        })
    }
}

pub(crate) async fn lock(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    super::configuration::lock(tx, schema_id).await
}

pub(crate) fn fingerprint(value: &serde_json::Value) -> Result<String, Status> {
    super::snapshot::fingerprint(value)
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ResultChange {
    pub event: super::model::EventId,
    pub kind: EffectKind,
    pub effective: super::model::EffectiveTime,
    pub quantity: rust_decimal::Decimal,
    pub acquisition: rust_decimal::Decimal,
    pub carrying: rust_decimal::Decimal,
    pub provisional: bool,
}

pub(super) fn result_changes(
    before_events: &[super::model::Event], before: &super::model::ReplayResult,
    after_events: &[super::model::Event], after: &super::model::ReplayResult,
) -> Result<Vec<ResultChange>, Status> {
    use rust_decimal::Decimal;
    use std::collections::BTreeMap;
    if before.pool != after.pool {
        return Err(Status::invalid_argument("Inventory results must describe the same pool"));
    }
    let mut changes = BTreeMap::new();
    let mut finality = BTreeMap::new();
    for (events, replay, sign) in [(before_events, before, -Decimal::ONE), (after_events, after, Decimal::ONE)] {
        for event in events {
            let Some(kind) = super::accounting_effects::classify(event, replay)? else { continue; };
            let effect = replay.value_effects.get(&event.id)
                .ok_or_else(|| Status::data_loss("Inventory event has no valuation result"))?;
            let states = finality.entry((event.id, kind, event.order.time)).or_insert((None, None));
            if sign.is_sign_negative() { states.0 = Some(effect.provisional); } else { states.1 = Some(effect.provisional); }
            let quantity = replay.quantity_effects.get(&event.id).into_iter().flat_map(|locations| locations.values())
                .try_fold(Decimal::ZERO, |sum, value| super::allocation::add(sum, *value))?;
            let change = changes.entry((event.id, kind, event.order.time)).or_insert(ResultChange {
                event: event.id, kind, effective: event.order.time, quantity: Decimal::ZERO,
                acquisition: Decimal::ZERO, carrying: Decimal::ZERO, provisional: false,
            });
            let signed = |value: Decimal| value.checked_mul(sign).ok_or_else(|| Status::out_of_range("Inventory result overflow"));
            change.quantity = super::allocation::add(change.quantity, signed(quantity)?)?;
            change.acquisition = super::allocation::add(change.acquisition, signed(*effect.acquisition.amount())?)?;
            change.carrying = super::allocation::add(change.carrying, signed(*effect.carrying.amount())?)?;
            change.provisional = effect.provisional;
        }
    }
    Ok(changes.into_iter().filter_map(|(key, change)| {
        let (before, after) = finality[&key];
        (!change.quantity.is_zero() || !change.acquisition.is_zero() || !change.carrying.is_zero()
            || before.zip(after).is_some_and(|(before, after)| before != after)).then_some(change)
    }).collect())
}

pub(super) async fn publish_results(
    tx: &mut Transaction<'_, Postgres>, operation: super::calculation::Operation,
    calculation: &super::calculation::Calculation, reason: &str,
) -> Result<(), Status> {
    let inputs = calculation.snapshot.inputs();
    let after = calculation.snapshot.verify()?;
    let previous = if let Some(id) = calculation.previous_id {
        Some(super::calculation::load(&mut **tx, operation.schema_id, calculation.pool_id, id).await?)
    } else { None };
    let before_events = previous.as_ref().map(|value| value.snapshot.inputs().events()).unwrap_or(&[]);
    let before = match &previous {
        Some(value) => value.snapshot.verify()?,
        None => super::engine::replay(inputs.pool(), &[], &[])?,
    };
    for change in result_changes(before_events, &before, inputs.events(), &after)? {
        let (date, instant) = match change.effective {
            super::model::EffectiveTime::Date(value) => (Some(jiff_sqlx::Date::from(value)), None),
            super::model::EffectiveTime::Instant(value) => (None, Some(jiff_sqlx::Timestamp::from(value))),
        };
        let previous_result: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM inventory_results WHERE schema_id = $1 AND pool_id = $2 AND event_id = $3 ORDER BY id DESC LIMIT 1",
        ).bind(operation.schema_id).bind(calculation.pool_id).bind(change.event.0)
            .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let inserted = sqlx::query(
            "INSERT INTO inventory_results (schema_id, operation_id, calculation_id, pool_id, event_id, previous_result_id,
                 kind, effective_date, effective_instant, quantity_change, acquisition_change, carrying_change, currency, unit,
                 provisional, source_table_id, source_row_id, source_revision, document_number, reason, actor_id)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                 source_table_id, source_row_id, source_revision, $16, $17, $18
             FROM inventory_events WHERE schema_id = $1 AND id = $5",
        ).bind(operation.schema_id).bind(operation.id).bind(calculation.id).bind(calculation.pool_id)
            .bind(change.event.0).bind(previous_result).bind(change.kind.storage()).bind(date).bind(instant)
            .bind(change.quantity).bind(change.acquisition).bind(change.carrying)
            .bind(inputs.pool().currency.iso_alpha_code).bind(&inputs.pool().unit).bind(change.provisional)
            .bind(format!("inventory/{}/{}", calculation.id, change.event.0)).bind(reason).bind(operation.actor_id)
            .execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
        if inserted != 1 { return Err(Status::data_loss("Inventory result source event is missing")); }
    }
    Ok(())
}

pub(super) async fn result_row(
    tx: &mut Transaction<'_, Postgres>, phase: crate::capabilities::contracts::RowPhase,
    context: &crate::capabilities::contracts::RowContext<'_, ()>,
) -> Result<(), Status> {
    use crate::capabilities::contracts::{RowMutation, RowPhase};
    use crate::catalog::shared::table_source;
    let schema = context.table.schema_id;
    if matches!(context.table.table_name, super::tables::RESULTS | super::tables::RESULT_USES) {
        return Err(Status::failed_precondition("Inventory results and their recorded uses are immutable"));
    }
    if context.table.table_name == super::tables::RESULT_BINDINGS {
        let Some(id) = context.record_id else { return Ok(()); };
        if phase == RowPhase::BeforeWrite {
            let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_result_uses WHERE schema_id = $1 AND binding_id = $2)")
                .bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if used { return Err(Status::failed_precondition("An inventory result mapping with recorded uses must be retained")); }
            return Ok(());
        }
        if context.mutation == RowMutation::Delete { return Ok(()); }
        let (name, table, result, posting): (String, i64, i64, i64) = sqlx::query_as(
            "SELECT name, source_table_id, result_column_id, posting_column_id FROM inventory_result_bindings WHERE schema_id = $1 AND id = $2",
        ).bind(schema).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if name.trim().is_empty() || name.len() > 2048 || name.chars().any(char::is_control) {
            return Err(Status::invalid_argument("Name the inventory result mapping"));
        }
        let source = table_source::load(&mut **tx, table).await?;
        if source.schema_id != schema || source.storage.is_some() {
            return Err(Status::invalid_argument("Inventory results must be mapped to a company table in this profile"));
        }
        let valid: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns result
                 JOIN table_definition_links link ON link.column_id = result.id
                 JOIN table_definitions target ON target.id = link.linked_table_id
                 JOIN table_definition_columns posting ON posting.id = $4
                 WHERE result.id = $3 AND result.table_definition_id = $2 AND posting.table_definition_id = $2
                     AND target.schema_id = $1 AND target.canonical_table_name = 'inventory_results' AND NOT target.deleted
                     AND LOWER(posting.field_type) = 'boolean')",
        ).bind(schema).bind(table).bind(result).bind(posting).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !valid { return Err(Status::invalid_argument("Select a link to inventory results and a Boolean posting column")); }
        let duplicate: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM inventory_result_bindings WHERE schema_id = $1 AND source_table_id = $2 AND id <> $3 AND NOT deleted)",
        ).bind(schema).bind(table).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate { return Err(Status::already_exists("This company table already consumes inventory results")); }
        let posting_physical: String = sqlx::query_scalar("SELECT physical_name FROM table_definition_columns WHERE id = $1")
            .bind(posting).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let posted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} AND NOT deleted AND {} = TRUE)",
            source.physical_relation(), source.scope_predicate(), table_source::quote(&posting_physical),
        ))).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if posted { return Err(Status::failed_precondition("Configure inventory result consumption before posting company rows")); }
        return Ok(());
    }
    let bindings: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT binding.id, result.physical_name, posting.physical_name FROM inventory_result_bindings binding
         JOIN table_definition_columns result ON result.id = binding.result_column_id
         JOIN table_definition_columns posting ON posting.id = binding.posting_column_id
         WHERE binding.schema_id = $1 AND binding.source_table_id = $2 AND NOT binding.deleted",
    ).bind(schema).bind(context.table.table_definition_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if bindings.is_empty() { return Ok(()); }
    lock(tx, schema).await?;
    let Some(record) = context.record_id else { return Ok(()); };
    for (binding, result_column, posting_column) in bindings {
        let used: Option<i64> = sqlx::query_scalar("SELECT result_id FROM inventory_result_uses WHERE binding_id = $1 AND table_id = $2 AND record_id = $3")
            .bind(binding).bind(context.table.table_definition_id).bind(record).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        if context.mutation == RowMutation::Delete {
            if used.is_some() { return Err(Status::failed_precondition("A consumed inventory result must be corrected through a new result and posting")); }
            continue;
        }
        if phase != RowPhase::AfterWrite { continue; }
        let source = table_source::load(&mut **tx, context.table.table_definition_id).await?;
        let (result, posted): (Option<i64>, Option<bool>) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {}, {} FROM {} WHERE id = $1 AND {}",
            table_source::quote(&result_column), table_source::quote(&posting_column), source.physical_relation(), source.scope_predicate(),
        ))).bind(record).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if let Some(original) = used {
            if result != Some(original) || posted != Some(true) {
                return Err(Status::failed_precondition("A posted inventory result reference and posting flag must be retained"));
            }
            continue;
        }
        if posted != Some(true) { continue; }
        let result = result.ok_or_else(|| Status::invalid_argument("Select an inventory result before posting"))?;
        let valid: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_results WHERE schema_id = $1 AND id = $2)")
            .bind(schema).bind(result).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !valid { return Err(Status::invalid_argument("Select an inventory result from this profile")); }
        let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_result_uses WHERE binding_id = $1 AND result_id = $2)")
            .bind(binding).bind(result).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate { return Err(Status::already_exists("This inventory result was already posted through this mapping")); }
        let actor = context.actor_id.ok_or_else(|| Status::unauthenticated("An inventory result posting needs an actor"))?;
        sqlx::query("INSERT INTO inventory_result_uses (schema_id, binding_id, result_id, table_id, record_id, source_revision, actor_id) VALUES ($1, $2, $3, $4, $5, $6, $7)")
            .bind(schema).bind(binding).bind(result).bind(context.table.table_definition_id).bind(record).bind(context.revision).bind(actor)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}
