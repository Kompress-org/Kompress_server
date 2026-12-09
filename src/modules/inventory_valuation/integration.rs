use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::repo::{columns as column_repo, tables as table_repo};
use crate::catalog::shared::table_source;
use crate::catalog::shared::typed_column::{BooleanColumn, LinkColumn, ResolvedTable, RowReadable};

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
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-868d2a8c6d40",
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
                    .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-cd6612bd1d20"))?;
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
                        .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-84d328fa581d"))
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
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-3eda06d2c461",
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
}

impl InventoryResultBinding {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        id: i64,
    ) -> Result<Self, Status> {
        sqlx::query_as!(
            InventoryResultBinding,
            "SELECT id, schema_id, name, source_table_id, result_column_id, posting_column_id
             FROM result_outputs WHERE schema_id = $1 AND id = $2",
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
            "SELECT id, schema_id, name, source_table_id, result_column_id, posting_column_id
             FROM result_outputs WHERE schema_id = $1 AND source_table_id = $2 AND NOT deleted",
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-24f3a47a975b",
            ));
        }
        Ok(())
    }

    async fn columns(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(LinkColumn, BooleanColumn), Status> {
        let invalid_mapping = || {
            crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-5d523f8c4c56",
            )
        };
        let result = column_repo::by_id(&mut **tx, self.result_column_id)
            .await?
            .ok_or_else(invalid_mapping)?;
        let posting = column_repo::by_id(&mut **tx, self.posting_column_id)
            .await?
            .ok_or_else(invalid_mapping)?;
        let result = LinkColumn::resolve(&result, self.source_table_id)
            .map_err(|_| invalid_mapping())?;
        let posting = BooleanColumn::resolve(&posting, self.source_table_id)
            .map_err(|_| invalid_mapping())?;
        Ok((result, posting))
    }

    async fn validate(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        if self.name.trim().is_empty()
            || self.name.len() > 2048
            || self.name.chars().any(char::is_control)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-becb1904fca2",
            ));
        }
        let source = table_source::load(&mut **tx, self.source_table_id).await?;
        if source.schema_id != self.schema_id || source.storage.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6601f1caf161",
            ));
        }
        let (result, posting) = self.columns(tx).await?;
        let target_id = table_repo::id_in_schema(&mut **tx, self.schema_id, super::tables::RESULTS)
            .await
            .map_err(crate::error::internal)?;
        if target_id != Some(result.target_table_id()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-5d523f8c4c56",
            ));
        }
        let duplicate: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM result_outputs WHERE schema_id = $1 AND source_table_id = $2 AND id <> $3 AND NOT deleted) AS \"exists!\"",
            self.schema_id,
            self.source_table_id,
            self.id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-75e1602320ee",
            ));
        }
        let target = ResolvedTable::from_source(self.source_table_id, &source);
        let posted: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} AND NOT deleted AND {} = TRUE)",
            target.relation(),
            source.scope_predicate(),
            posting.quoted(),
        )))
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if posted {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-e07d6fbbb5a8",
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
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-887700c5af86",
                ));
            }
            return Ok(());
        }
        if phase != RowPhase::AfterWrite {
            return Ok(());
        }
        let source = table_source::load(&mut **tx, context.table.table_definition_id).await?;
        let target = ResolvedTable::from_source(context.table.table_definition_id, &source);
        let (result_column, posting_column) = self.columns(tx).await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {} AS result, {} AS posted FROM {} WHERE id = $1 AND {}",
            result_column.quoted(),
            posting_column.quoted(),
            target.relation(),
            source.scope_predicate(),
        )))
        .bind(record)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let result = result_column.read_from_row(&row, "result")?;
        let posted = posting_column.read_from_row(&row, "posted")?;
        if let Some(original) = used {
            if result != Some(original) || posted != Some(true) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-64f4d1760be6",
                ));
            }
            return Ok(());
        }
        if posted != Some(true) {
            return Ok(());
        }
        let result = result
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-d80e94e34dc4"))?;
        let valid: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM stock_results WHERE schema_id = $1 AND id = $2) AS \"exists!\"",
            self.schema_id,
            result,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !valid {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-940ec0b1c8fc",
            ));
        }
        let duplicate: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM result_uses WHERE binding_id = $1 AND result_id = $2) AS \"exists!\"", self.id, result).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-a59cc7bfb8e1",
            ));
        }
        let actor = context
            .actor_id
            .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-1bc9d5b23026"))?;
        let use_id: i64 = sqlx::query_scalar("INSERT INTO result_uses (schema_id, binding_id, result_id, table_id, record_id, source_revision, actor_id) VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id")
            .bind(self.schema_id).bind(self.id).bind(result).bind(context.table.table_definition_id).bind(record).bind(context.revision).bind(actor)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        // The posted row keeps the result it consumed and its posting flag.
        let spec = crate::tables_data::row_locks::RowLockSpec {
            owner_module: "inventory_valuation".into(),
            owner_ref: format!("result_use:{use_id}"),
            lock_level: crate::tables_data::row_locks::RowLockLevel::Columns,
            locked_columns: vec![result_column.physical().to_owned(), posting_column.physical().to_owned()],
            allow_projection_columns: Vec::new(),
            locked_by: Some(actor),
            reason: "inventory_result_consumed".into(),
        };
        crate::tables_data::row_locks::acquire_row_locks_batch_in_tx(
            &mut **tx,
            self.schema_id,
            context.table.table_definition_id,
            &[record],
            &spec,
        )
        .await?;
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
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-f65fb52754ec",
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
