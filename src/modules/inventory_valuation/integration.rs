use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::table_source;

pub(crate) use super::accounting::BusinessDate;
pub(crate) use super::accounting_effects::EffectKind;
pub(crate) use super::configuration_model::RecognitionTrigger;
pub(crate) use super::model::RecordIdentity;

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
pub(super) struct InventoryResult {
    pub event: super::model::EventId,
    pub kind: EffectKind,
    pub effective: super::model::EffectiveTime,
    pub quantity: rust_decimal::Decimal,
    pub acquisition: crate::column_types::money::IsoMoney,
    pub carrying: crate::column_types::money::IsoMoney,
    pub provisional: bool,
}

impl InventoryResult {
    pub(super) fn between(
        before_events: &[super::model::Event],
        before: &super::model::ReplayResult,
        after_events: &[super::model::Event],
        after: &super::model::ReplayResult,
    ) -> Result<Vec<Self>, Status> {
        use rust_decimal::Decimal;
        use std::collections::BTreeMap;
        if before.pool != after.pool {
            return Err(Status::invalid_argument(
                "Inventory results must describe the same pool",
            ));
        }
        let mut changes = BTreeMap::new();
        let mut finality = BTreeMap::new();
        for (events, replay, sign) in [
            (before_events, before, -Decimal::ONE),
            (after_events, after, Decimal::ONE),
        ] {
            for event in events {
                let Some(kind) = super::accounting_effects::classify(event, replay)? else {
                    continue;
                };
                let effect = replay
                    .value_effects
                    .get(&event.id)
                    .ok_or_else(|| Status::data_loss("Inventory event has no valuation result"))?;
                let states = finality
                    .entry((event.id, kind, event.order.time))
                    .or_insert((None, None));
                if sign.is_sign_negative() {
                    states.0 = Some(effect.provisional);
                } else {
                    states.1 = Some(effect.provisional);
                }
                let quantity = replay
                    .quantity_effects
                    .get(&event.id)
                    .into_iter()
                    .flat_map(|locations| locations.values())
                    .try_fold(Decimal::ZERO, |sum, value| {
                        super::allocation::add(sum, *value)
                    })?;
                let change = changes
                    .entry((event.id, kind, event.order.time))
                    .or_insert(Self {
                        event: event.id,
                        kind,
                        effective: event.order.time,
                        quantity: Decimal::ZERO,
                        acquisition: crate::column_types::money::IsoMoney::from_decimal(
                            Decimal::ZERO,
                            after.pool.currency,
                        ),
                        carrying: crate::column_types::money::IsoMoney::from_decimal(
                            Decimal::ZERO,
                            after.pool.currency,
                        ),
                        provisional: false,
                    });
                let signed = |value: Decimal| {
                    value
                        .checked_mul(sign)
                        .ok_or_else(|| Status::out_of_range("Inventory result overflow"))
                };
                change.quantity = super::allocation::add(change.quantity, signed(quantity)?)?;
                let acquisition = if sign.is_sign_negative() {
                    -effect.acquisition
                } else {
                    effect.acquisition
                };
                let carrying = if sign.is_sign_negative() {
                    -effect.carrying
                } else {
                    effect.carrying
                };
                change.acquisition = change
                    .acquisition
                    .add(acquisition)
                    .map_err(crate::error::money)?;
                change.carrying = change.carrying.add(carrying).map_err(crate::error::money)?;
                change.provisional = effect.provisional;
            }
        }
        Ok(changes
            .into_iter()
            .filter_map(|(key, change)| {
                let (before, after) = finality[&key];
                (!change.quantity.is_zero()
                    || !change.acquisition.is_zero()
                    || !change.carrying.is_zero()
                    || before
                        .zip(after)
                        .is_some_and(|(before, after)| before != after))
                .then_some(change)
            })
            .collect())
    }

    async fn persist(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        publication: &InventoryResultPublication<'_>,
    ) -> Result<(), Status> {
        let operation = publication.operation;
        let calculation = publication.calculation;
        let inputs = calculation.snapshot.inputs();
        let reason = publication.reason;
        let (date, instant) = match self.effective {
            super::model::EffectiveTime::Date(value) => (Some(jiff_sqlx::Date::from(value)), None),
            super::model::EffectiveTime::Instant(value) => {
                (None, Some(jiff_sqlx::Timestamp::from(value)))
            }
        };
        let previous_result: Option<i64> = sqlx::query_scalar!(
            "SELECT id FROM stock_results WHERE schema_id = $1 AND pool_id = $2 AND event_id = $3 ORDER BY id DESC LIMIT 1",
            operation.schema_id,
            calculation.pool_id,
            self.event.0,
        )
            .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let inserted = sqlx::query!(
            "INSERT INTO stock_results (schema_id, operation_id, calculation_id, pool_id, event_id, previous_result_id,
                 kind, effective_date, effective_instant, quantity_change, acquisition_change, carrying_change, currency, unit,
                 provisional, source_table_id, source_row_id, source_revision, document_number, reason, actor_id)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                 source_table_id, source_row_id, source_revision, $16, $17, $18
             FROM stock_moves WHERE schema_id = $1 AND id = $5",
            operation.schema_id,
            operation.id,
            calculation.id,
            calculation.pool_id,
            self.event.0,
            previous_result,
            self.kind.storage(),
            date as _,
            instant as _,
            self.quantity,
            *self.acquisition.amount(),
            *self.carrying.amount(),
            inputs.pool().currency.iso_alpha_code,
            &inputs.pool().unit,
            self.provisional,
            format!("inventory/{}/{}", calculation.id, self.event.0),
            reason,
            operation.actor_id,
        )
            .execute(&mut **tx).await.map_err(crate::error::internal)?.rows_affected();
        if inserted != 1 {
            return Err(Status::data_loss(
                "Inventory result source event is missing",
            ));
        }
        Ok(())
    }
}

pub(super) struct InventoryResultPublication<'a> {
    operation: super::calculation::Operation,
    calculation: &'a super::calculation::Calculation,
    reason: &'a str,
}

impl<'a> InventoryResultPublication<'a> {
    pub(super) fn new(
        operation: super::calculation::Operation,
        calculation: &'a super::calculation::Calculation,
        reason: &'a str,
    ) -> Self {
        Self {
            operation,
            calculation,
            reason,
        }
    }

    pub(super) async fn publish(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let inputs = self.calculation.snapshot.inputs();
        let after = self.calculation.snapshot.verify()?;
        let previous = if let Some(id) = self.calculation.previous_id {
            Some(
                super::calculation::load(
                    &mut **tx,
                    self.operation.schema_id,
                    self.calculation.pool_id,
                    id,
                )
                .await?,
            )
        } else {
            None
        };
        let before_events = previous
            .as_ref()
            .map(|value| value.snapshot.inputs().events())
            .unwrap_or(&[]);
        let before = match &previous {
            Some(value) => value.snapshot.verify()?,
            None => super::engine::replay(inputs.pool(), &[], &[])?,
        };
        for result in InventoryResult::between(before_events, &before, inputs.events(), &after)? {
            result.persist(tx, self).await?;
        }
        Ok(())
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct InventoryResultBinding {
    id: i64,
    schema_id: i64,
    name: String,
    source_table_id: i64,
    result_column_id: i64,
    posting_column_id: i64,
    result_column: String,
    posting_column: String,
}

impl InventoryResultBinding {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        id: i64,
    ) -> Result<Self, Status> {
        sqlx::query_as!(
            InventoryResultBinding,
            "SELECT binding.id, binding.schema_id, binding.name, binding.source_table_id, binding.result_column_id,
                    binding.posting_column_id, result.physical_name AS result_column, posting.physical_name AS posting_column
             FROM result_outputs binding
             JOIN table_definition_columns result ON result.id = binding.result_column_id
             JOIN table_definition_columns posting ON posting.id = binding.posting_column_id
             WHERE binding.schema_id = $1 AND binding.id = $2",
            schema,
            id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)
    }

    async fn for_table(
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table: i64,
    ) -> Result<Vec<Self>, Status> {
        sqlx::query_as!(
            InventoryResultBinding,
            "SELECT binding.id, binding.schema_id, binding.name, binding.source_table_id, binding.result_column_id,
                    binding.posting_column_id, result.physical_name AS result_column, posting.physical_name AS posting_column
             FROM result_outputs binding
             JOIN table_definition_columns result ON result.id = binding.result_column_id
             JOIN table_definition_columns posting ON posting.id = binding.posting_column_id
             WHERE binding.schema_id = $1 AND binding.source_table_id = $2 AND NOT binding.deleted",
            schema,
            table,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)
    }

    async fn require_unused(
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        id: i64,
    ) -> Result<(), Status> {
        let used: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM result_uses WHERE schema_id = $1 AND binding_id = $2) AS \"exists!\"", schema, id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(Status::failed_precondition(
                "An inventory result mapping with recorded uses must be retained",
            ));
        }
        Ok(())
    }

    async fn validate(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        if self.name.trim().is_empty()
            || self.name.len() > 2048
            || self.name.chars().any(char::is_control)
        {
            return Err(Status::invalid_argument(
                "Name the inventory result mapping",
            ));
        }
        let source = table_source::load(&mut **tx, self.source_table_id).await?;
        if source.schema_id != self.schema_id || source.storage.is_some() {
            return Err(Status::invalid_argument(
                "Inventory results must be mapped to a company table in this profile",
            ));
        }
        let posting = sqlx::query_scalar!(
            "SELECT posting.field_type FROM table_definition_columns result
                 JOIN table_definition_links link ON link.column_id = result.id
                 JOIN active_table_definitions target ON target.id = link.linked_table_id
                 JOIN table_definition_columns posting ON posting.id = $4
                 WHERE result.id = $3 AND result.table_definition_id = $2 AND posting.table_definition_id = $2
                     AND target.schema_id = $1 AND target.canonical_table_name = 'stock_results'",
            self.schema_id,
            self.source_table_id,
            self.result_column_id,
            self.posting_column_id,
        ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let posting_type = posting
            .as_ref()
            .map(|value| super::binding::parse_stored_field_type(value))
            .transpose()
            .map_err(crate::error::internal)?;
        if posting_type != Some(common::field_type::FieldType::Boolean) {
            return Err(Status::invalid_argument(
                "Select a link to inventory results and a Boolean posting column",
            ));
        }
        let duplicate: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM result_outputs WHERE schema_id = $1 AND source_table_id = $2 AND id <> $3 AND NOT deleted) AS \"exists!\"",
            self.schema_id,
            self.source_table_id,
            self.id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate {
            return Err(Status::already_exists(
                "This company table already consumes inventory results",
            ));
        }
        let posted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} AND NOT deleted AND {} = TRUE)",
            source.physical_relation(),
            source.scope_predicate(),
            table_source::quote(&self.posting_column),
        )))
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if posted {
            return Err(Status::failed_precondition(
                "Configure inventory result consumption before posting company rows",
            ));
        }
        Ok(())
    }

    async fn consume(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
        record: i64,
    ) -> Result<(), Status> {
        let used: Option<i64> = sqlx::query_scalar!("SELECT result_id FROM result_uses WHERE binding_id = $1 AND table_id = $2 AND record_id = $3", self.id, context.table.table_definition_id, record).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        if context.mutation == RowMutation::Delete {
            if used.is_some() {
                return Err(Status::failed_precondition(
                    "A consumed inventory result must be corrected through a new result and posting",
                ));
            }
            return Ok(());
        }
        if phase != RowPhase::AfterWrite {
            return Ok(());
        }
        let source = table_source::load(&mut **tx, context.table.table_definition_id).await?;
        let (result, posted): (Option<i64>, Option<bool>) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT {}, {} FROM {} WHERE id = $1 AND {}",
                table_source::quote(&self.result_column),
                table_source::quote(&self.posting_column),
                source.physical_relation(),
                source.scope_predicate(),
            )))
            .bind(record)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        if let Some(original) = used {
            if result != Some(original) || posted != Some(true) {
                return Err(Status::failed_precondition(
                    "A posted inventory result reference and posting flag must be retained",
                ));
            }
            return Ok(());
        }
        if posted != Some(true) {
            return Ok(());
        }
        let result = result
            .ok_or_else(|| Status::invalid_argument("Select an inventory result before posting"))?;
        let valid: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM stock_results WHERE schema_id = $1 AND id = $2) AS \"exists!\"",
            self.schema_id,
            result,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !valid {
            return Err(Status::invalid_argument(
                "Select an inventory result from this profile",
            ));
        }
        let duplicate: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM result_uses WHERE binding_id = $1 AND result_id = $2) AS \"exists!\"", self.id, result).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate {
            return Err(Status::already_exists(
                "This inventory result was already posted through this mapping",
            ));
        }
        let actor = context
            .actor_id
            .ok_or_else(|| Status::unauthenticated("An inventory result posting needs an actor"))?;
        sqlx::query!("INSERT INTO result_uses (schema_id, binding_id, result_id, table_id, record_id, source_revision, actor_id) VALUES ($1, $2, $3, $4, $5, $6, $7)", self.schema_id, self.id, result, context.table.table_definition_id, record, context.revision, actor)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        Ok(())
    }
}

pub(super) async fn result_row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if matches!(
        context.table.table_name,
        super::tables::RESULTS | super::tables::RESULT_USES
    ) {
        return Err(Status::failed_precondition(
            "Inventory results and their recorded uses are immutable",
        ));
    }
    if context.table.table_name == super::tables::RESULT_BINDINGS {
        let Some(id) = context.record_id else {
            return Ok(());
        };
        if phase == RowPhase::BeforeWrite {
            return InventoryResultBinding::require_unused(tx, schema, id).await;
        }
        if context.mutation == RowMutation::Delete {
            return Ok(());
        }
        return InventoryResultBinding::load(tx, schema, id)
            .await?
            .validate(tx)
            .await;
    }
    let bindings =
        InventoryResultBinding::for_table(tx, schema, context.table.table_definition_id).await?;
    if bindings.is_empty() {
        return Ok(());
    }
    lock(tx, schema).await?;
    let Some(record) = context.record_id else {
        return Ok(());
    };
    for binding in bindings {
        binding.consume(tx, phase, context, record).await?;
    }
    Ok(())
}
