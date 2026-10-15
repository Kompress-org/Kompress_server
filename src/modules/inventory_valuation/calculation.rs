use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Row, Transaction, postgres::PgRow};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::table_source;

use super::binding::Binding;
use super::configuration::{self, Settings};
use super::model::{CalculationState, EffectiveTime, Pool, RecordIdentity, ReplayResult};
use super::snapshot::{Inputs, Snapshot, fingerprint, impact_projection};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceDependency {
    pub source: RecordIdentity,
    pub revision: i64,
    pub deleted: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct BindingDependency {
    pub binding_id: i64,
    pub accepted_revision_id: i64,
    pub fingerprint: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Dependencies {
    pub sources: Vec<SourceDependency>,
    pub bindings: Vec<BindingDependency>,
    pub quantity_target_ids: Vec<i64>,
}

impl Dependencies {
    fn canonicalize(&mut self) -> Result<(), Status> {
        self.sources.sort_by_key(|source| source.source);
        self.bindings.sort_by_key(|binding| binding.binding_id);
        self.quantity_target_ids.sort_unstable();
        if self.quantity_target_ids.iter().any(|id| *id <= 0)
            || self
                .quantity_target_ids
                .windows(2)
                .any(|ids| ids[0] == ids[1])
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-28c2ca30d80d",
            ));
        }
        let mut sources = BTreeSet::new();
        let mut bindings = BTreeSet::new();
        for source in &self.sources {
            if source.source.table_id <= 0
                || source.source.row_id <= 0
                || source.revision <= 0
                || !sources.insert(source.source)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1df0037da382",
                ));
            }
        }
        for binding in &self.bindings {
            if binding.binding_id <= 0
                || binding.accepted_revision_id <= 0
                || binding.fingerprint.is_empty()
                || !bindings.insert(binding.binding_id)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a671441a7fb5",
                ));
            }
        }
        Ok(())
    }

    async fn check(
        &self,
        connection: &mut PgConnection,
        schema_id: i64,
        pool_id: i64,
    ) -> Result<(), Status> {
        let quantity_target_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM inventory_quantity_targets WHERE schema_id = $1 AND pool_id = $2 ORDER BY id",
        ).bind(schema_id).bind(pool_id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        if quantity_target_ids != self.quantity_target_ids {
            return Err(stale("Inventory quantity target adoption changed"));
        }
        for dependency in &self.sources {
            let source = table_source::load(&mut *connection, dependency.source.table_id).await?;
            if source.schema_id != schema_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-c8f673d6191b",
                ));
            }
            let revision = crate::tables_data::read_source_record(
                &mut *connection,
                dependency.source.table_id,
                dependency.source.row_id,
                &[],
            )
            .await
            .map(|row| (row.revision, row.deleted))
            .ok();
            if revision != Some((dependency.revision, dependency.deleted)) {
                return Err(stale("A source row changed or was deleted"));
            }
        }
        for dependency in &self.bindings {
            let revision: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM inventory_binding_revisions WHERE schema_id = $1 AND binding_id = $2 ORDER BY id DESC LIMIT 1",
            ).bind(schema_id).bind(dependency.binding_id).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
            let binding = Binding::load(&mut *connection, schema_id, dependency.binding_id).await?;
            if revision != Some(dependency.accepted_revision_id)
                || binding.fingerprint()? != dependency.fingerprint
                || binding.preflight_fingerprint.as_deref() != Some(dependency.fingerprint.as_str())
            {
                return Err(stale("Inventory binding configuration or adoption changed"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Operation {
    pub schema_id: i64,
    pub actor_id: Uuid,
    pub id: i64,
}

#[derive(Clone, Debug)]
pub(super) struct Calculation {
    pub id: i64,
    pub pool_id: i64,
    pub operation_id: i64,
    pub previous_id: Option<i64>,
    pub expected_generation: i64,
    pub policy_revision_id: i64,
    pub state: CalculationState,
    pub dependency_fingerprint: String,
    pub dependencies: Dependencies,
    pub snapshot: Snapshot,
    pub impact: Value,
}

struct PoolVersion {
    generation: i64,
    active_id: Option<i64>,
}

fn stale(detail: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-dd816e6cb377",
        &[("detail0", format!("{}", detail))],
    )
}

fn state(value: &str) -> Result<CalculationState, Status> {
    match value {
        "preparing" => Ok(CalculationState::Preparing),
        "ready" => Ok(CalculationState::Ready),
        "active" => Ok(CalculationState::Active),
        "superseded" => Ok(CalculationState::Superseded),
        "failed" => Ok(CalculationState::Failed),
        _ => Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-c7d358e9b563",
        )),
    }
}

async fn pool_version(
    connection: &mut PgConnection,
    id: i64,
    pool: &Pool,
) -> Result<PoolVersion, Status> {
    let row = sqlx::query(
        "SELECT item_table_id, item_row_id, base_unit, currency, generation, active_calculation_id
         FROM inventory_pools WHERE schema_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(pool.profile_id)
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-f9a79c4f303a"))?;
    let item = RecordIdentity {
        table_id: row
            .try_get("item_table_id")
            .map_err(crate::error::internal)?,
        row_id: row.try_get("item_row_id").map_err(crate::error::internal)?,
    };
    let unit: String = row.try_get("base_unit").map_err(crate::error::internal)?;
    let currency: String = row.try_get("currency").map_err(crate::error::internal)?;
    if item != pool.item || unit != pool.unit || currency != pool.currency.iso_alpha_code {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-abb8930cbe13",
        ));
    }
    let generation: i64 = row.try_get("generation").map_err(crate::error::internal)?;
    let active_id: Option<i64> = row
        .try_get("active_calculation_id")
        .map_err(crate::error::internal)?;
    if generation < 0 || (generation == 0) != active_id.is_none() {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-507ba1da7f92",
        ));
    }
    Ok(PoolVersion {
        generation,
        active_id,
    })
}

async fn policy_revision(connection: &mut PgConnection, pool: &Pool) -> Result<i64, Status> {
    let settings = Settings::load(connection, pool.profile_id).await?;
    if settings.currency != pool.currency.iso_alpha_code || settings.cutover != pool.cutover {
        return Err(stale("Inventory valuation currency or cutover changed"));
    }
    let row = sqlx::query(
        "SELECT id, snapshot FROM inventory_policy_revisions WHERE schema_id = $1 AND settings_id = $2 ORDER BY id DESC LIMIT 1",
    ).bind(pool.profile_id).bind(settings.id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-2e278f636a79"))?;
    let snapshot: Value = row.try_get("snapshot").map_err(crate::error::internal)?;
    if snapshot != settings.snapshot() {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-e57b27617d53",
        ));
    }
    row.try_get("id").map_err(crate::error::internal)
}

fn dependency_fingerprint(
    snapshot: &Snapshot,
    version: &PoolVersion,
    policy: i64,
    dependencies: &Dependencies,
) -> Result<String, Status> {
    fingerprint(
        &json!({ "input": snapshot.input_fingerprint(), "generation": version.generation,
        "previous": version.active_id, "policy_revision": policy, "dependencies": dependencies }),
    )
}

// Calculations and activation affect inventory storage only; ERP facts are read inputs.
pub(super) async fn stage(
    tx: &mut Transaction<'_, Postgres>,
    operation: Operation,
    pool_id: i64,
    snapshot: Snapshot,
    mut dependencies: Dependencies,
) -> Result<Calculation, Status> {
    let setup = snapshot.inputs().pool();
    if operation.schema_id != setup.profile_id {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a94136ed7a2d",
        ));
    }
    let after = snapshot.verify()?;
    dependencies.canonicalize()?;
    configuration::lock(tx, operation.schema_id).await?;
    let owned_operation: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM inventory_operations WHERE schema_id = $1 AND id = $2 AND actor_id = $3)",
    ).bind(operation.schema_id).bind(operation.id).bind(operation.actor_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !owned_operation {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-49d99f8234fb",
        ));
    }
    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM inventory_calculations WHERE schema_id = $1 AND pool_id = $2 AND operation_id = $3 ORDER BY id LIMIT 1",
    ).bind(operation.schema_id).bind(pool_id).bind(operation.id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if let Some(id) = existing {
        let existing = load(&mut **tx, operation.schema_id, pool_id, id).await?;
        if existing.snapshot.input_fingerprint() != snapshot.input_fingerprint()
            || existing.dependencies != dependencies
        {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-f3060d2f4565",
            ));
        }
        return Ok(existing);
    }
    let version = pool_version(&mut **tx, pool_id, setup).await?;
    let policy = policy_revision(&mut **tx, setup).await?;
    dependencies
        .check(&mut **tx, operation.schema_id, pool_id)
        .await?;
    let (before_events, before) = match version.active_id {
        Some(id) => {
            let previous = load(&mut **tx, operation.schema_id, pool_id, id).await?;
            if previous.state != CalculationState::Active
                || previous.expected_generation.checked_add(1) != Some(version.generation)
            {
                return Err(crate::i18n::status(
                    tonic::Code::DataLoss,
                    "server-bd2653c8d5d7",
                ));
            }
            (
                previous.snapshot.inputs().events().to_vec(),
                previous.snapshot.verify()?,
            )
        }
        None => (
            vec![],
            Inputs::new(setup.clone(), vec![], vec![]).evaluate()?,
        ),
    };
    let mut impact = impact_projection(&super::impact::compare(&before, &after)?);
    impact["accounting_effects"] = serde_json::to_value(super::accounting_effects::changes(
        &before_events,
        &before,
        snapshot.inputs().events(),
        &after,
    )?)
    .map_err(crate::error::internal)?;
    let dependency_fingerprint =
        dependency_fingerprint(&snapshot, &version, policy, &dependencies)?;
    let (inputs, result) = snapshot.encode()?;
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO inventory_calculations
             (schema_id, pool_id, operation_id, previous_calculation_id, expected_generation, policy_revision_id,
              calculation_policy_version, state, dependency_fingerprint, dependencies, inputs, result, impact)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 'ready', $8, $9, $10, $11, $12) RETURNING id",
    ).bind(operation.schema_id).bind(pool_id).bind(operation.id).bind(version.active_id).bind(version.generation)
        .bind(policy).bind(i64::from(snapshot.inputs().policy_version())).bind(&dependency_fingerprint)
        .bind(serde_json::to_value(&dependencies).map_err(crate::error::internal)?).bind(inputs).bind(result).bind(&impact)
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(Calculation {
        id,
        pool_id,
        operation_id: operation.id,
        previous_id: version.active_id,
        expected_generation: version.generation,
        policy_revision_id: policy,
        state: CalculationState::Ready,
        dependency_fingerprint,
        dependencies,
        snapshot,
        impact,
    })
}

pub(super) async fn load(
    connection: &mut PgConnection,
    schema_id: i64,
    pool_id: i64,
    id: i64,
) -> Result<Calculation, Status> {
    let row = sqlx::query(
        "SELECT id, pool_id, operation_id, previous_calculation_id, expected_generation, policy_revision_id,
                calculation_policy_version, state, dependency_fingerprint, dependencies, inputs, result, impact
         FROM inventory_calculations WHERE schema_id = $1 AND pool_id = $2 AND id = $3",
    ).bind(schema_id).bind(pool_id).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-eb0956c507a8"))?;
    decode(&row, schema_id)
}

fn decode(row: &PgRow, schema_id: i64) -> Result<Calculation, Status> {
    let snapshot = Snapshot::decode(
        row.try_get("inputs").map_err(crate::error::internal)?,
        row.try_get::<Option<Value>, _>("result")
            .map_err(crate::error::internal)?
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-2fff925e4316")
            })?,
    )?;
    let policy_version: i64 = row
        .try_get("calculation_policy_version")
        .map_err(crate::error::internal)?;
    if snapshot.inputs().pool().profile_id != schema_id
        || i64::from(snapshot.inputs().policy_version()) != policy_version
    {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-39dc008d42aa",
        ));
    }
    let mut dependencies: Dependencies = serde_json::from_value(
        row.try_get("dependencies")
            .map_err(crate::error::internal)?,
    )
    .map_err(|error| {
        Status::data_loss(format!("Invalid retained inventory dependencies: {error}"))
    })?;
    dependencies
        .canonicalize()
        .map_err(|error| Status::data_loss(error.message()))?;
    let result = Calculation {
        id: row.try_get("id").map_err(crate::error::internal)?,
        pool_id: row.try_get("pool_id").map_err(crate::error::internal)?,
        operation_id: row
            .try_get("operation_id")
            .map_err(crate::error::internal)?,
        previous_id: row
            .try_get("previous_calculation_id")
            .map_err(crate::error::internal)?,
        expected_generation: row
            .try_get("expected_generation")
            .map_err(crate::error::internal)?,
        policy_revision_id: row
            .try_get("policy_revision_id")
            .map_err(crate::error::internal)?,
        state: state(
            &row.try_get::<String, _>("state")
                .map_err(crate::error::internal)?,
        )?,
        dependency_fingerprint: row
            .try_get("dependency_fingerprint")
            .map_err(crate::error::internal)?,
        dependencies,
        snapshot,
        impact: row
            .try_get::<Option<Value>, _>("impact")
            .map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-684f64bb92cc"))?,
    };
    let expected = dependency_fingerprint(
        &result.snapshot,
        &PoolVersion {
            generation: result.expected_generation,
            active_id: result.previous_id,
        },
        result.policy_revision_id,
        &result.dependencies,
    )?;
    if expected != result.dependency_fingerprint {
        return Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-eae78d4de90f",
        ));
    }
    Ok(result)
}

pub(super) async fn check_preview_current(
    tx: &mut Transaction<'_, Postgres>,
    calculation: &Calculation,
) -> Result<(), Status> {
    if calculation.state != CalculationState::Ready {
        return Err(stale("Inventory calculation is no longer a ready preview"));
    }
    let setup = calculation.snapshot.inputs().pool();
    configuration::lock(tx, setup.profile_id).await?;
    let retained = load(
        &mut **tx,
        setup.profile_id,
        calculation.pool_id,
        calculation.id,
    )
    .await?;
    if retained.state != CalculationState::Ready
        || retained.dependency_fingerprint != calculation.dependency_fingerprint
    {
        return Err(stale("Inventory calculation changed or was invalidated"));
    }
    let version = pool_version(&mut **tx, calculation.pool_id, setup).await?;
    let policy = policy_revision(&mut **tx, setup).await?;
    calculation
        .dependencies
        .check(&mut **tx, setup.profile_id, calculation.pool_id)
        .await?;
    if dependency_fingerprint(
        &calculation.snapshot,
        &version,
        policy,
        &calculation.dependencies,
    )? != calculation.dependency_fingerprint
    {
        return Err(stale("Inventory pool or policy revision changed"));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub(super) enum HistoricalRevision {
    LatestCorrected,
    Recorded(i64),
}

pub(super) async fn historical(
    connection: &mut PgConnection,
    schema_id: i64,
    pool_id: i64,
    revision: HistoricalRevision,
    cutoff: EffectiveTime,
) -> Result<(i64, ReplayResult), Status> {
    let id = match revision {
        HistoricalRevision::Recorded(id) => id,
        HistoricalRevision::LatestCorrected => sqlx::query_scalar::<_, Option<i64>>(
            "SELECT active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema_id)
        .bind(pool_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .flatten()
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-8cd1716c1939"))?,
    };
    let calculation = load(connection, schema_id, pool_id, id).await?;
    if !matches!(
        calculation.state,
        CalculationState::Active | CalculationState::Superseded
    ) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-b2359adec97e",
        ));
    }
    calculation.snapshot.verify()?;
    Ok((id, calculation.snapshot.inputs().at(cutoff)?))
}
