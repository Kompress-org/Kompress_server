use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::repo::columns as column_repo;
use crate::catalog::shared::table_source;
use crate::catalog::shared::typed_column::{self, ResolvedTable, RowLock, RowVisibility, TextColumn};
use crate::column_types::money::require_iso_currency_code;

use super::binding::{Binding, ColumnKind};
use super::configuration_model::*;
use super::documents::{RefreshFailure, WarningReason};
use super::model::EffectiveTime;
use super::tables;

#[derive(Clone, Debug)]
pub(super) struct Settings {
    pub id: i64,
    pub schema_id: i64,
    pub currency: String,
    pub costing: CostingPolicy,
    pub precision: TemporalPrecision,
    pub cutover: EffectiveTime,
    pub provisional_closure: ProvisionalClosure,
    pub closed_period: ClosedPeriodTreatment,
    pub sales_enabled: bool,
    pub accounting_enabled: bool,
}

impl Settings {
    pub async fn load(connection: &mut PgConnection, schema_id: i64) -> Result<Self, Status> {
        Self::load_attributed(connection, schema_id)
            .await
            .map_err(Into::into)
    }

    pub async fn load_attributed(
        connection: &mut PgConnection,
        schema_id: i64,
    ) -> Result<Self, RefreshFailure> {
        let invalid = |status, reason| RefreshFailure::configuration(status, reason, Vec::new());
        let mut rows = sqlx::query!(
            "SELECT id, currency, costing_policy, temporal_precision, cutover_date AS \"cutover_date: jiff_sqlx::Date\",
                    cutover_instant AS \"cutover_instant: jiff_sqlx::Timestamp\", provisional_closure, closed_period_treatment, sales_enabled, accounting_enabled
             FROM stock_settings WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
            schema_id,
        ).fetch_all(connection).await.map_err(crate::error::internal)?;
        if rows.len() != 1 {
            return Err(invalid(
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-51143da09097"),
                WarningReason::SettingsCardinality,
            ));
        }
        let row = rows.remove(0);
        let currency = row.currency;
        require_iso_currency_code(&currency).map_err(|message| {
            invalid(
                Status::invalid_argument(message),
                WarningReason::InvalidCurrency,
            )
        })?;
        let precision = TemporalPrecision::parse(&row.temporal_precision)
            .map_err(|status| invalid(status, WarningReason::InvalidTemporalPrecision))?;
        let date: Option<jiff_sqlx::Date> = row.cutover_date;
        let instant: Option<jiff_sqlx::Timestamp> = row.cutover_instant;
        let cutover = match (precision, date, instant) {
            (TemporalPrecision::Date, Some(date), None) => EffectiveTime::Date(date.to_jiff()),
            (TemporalPrecision::Instant, None, Some(instant)) => {
                EffectiveTime::Instant(instant.to_jiff())
            }
            _ => {
                return Err(invalid(
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-a6b5e57920ca"),
                    WarningReason::InvalidStartDate,
                ));
            }
        };
        Ok(Self {
            id: row.id,
            schema_id,
            currency,
            costing: CostingPolicy::parse(&row.costing_policy)
                .map_err(|status| invalid(status, WarningReason::InvalidCostingPolicy))?,
            precision,
            cutover,
            provisional_closure: ProvisionalClosure::parse(&row.provisional_closure)
                .map_err(|status| invalid(status, WarningReason::InvalidClosurePolicy))?,
            closed_period: ClosedPeriodTreatment::parse(&row.closed_period_treatment)
                .map_err(|status| invalid(status, WarningReason::InvalidClosurePolicy))?,
            sales_enabled: row.sales_enabled,
            accounting_enabled: row.accounting_enabled,
        })
    }

    pub fn snapshot(&self) -> Value {
        json!({ "currency": self.currency, "costing_policy": self.costing,
            "temporal_precision": self.precision, "cutover": self.cutover.to_string(),
            "provisional_closure": self.provisional_closure, "closed_period_treatment": self.closed_period,
            "sales_enabled": self.sales_enabled, "accounting_enabled": self.accounting_enabled })
    }
}

pub(super) async fn lock(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended('inventory-profile:' || $1::TEXT, 0))",
        schema_id.to_string(),
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    if !tables::EDITABLE.contains(&context.table.table_name) {
        return Ok(());
    }
    let schema_id = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        lock(tx, schema_id).await?;
        if context.mutation == RowMutation::Delete {
            let id = record_id(context)?;
            let used: bool = match context.table.table_name {
                tables::SETTINGS => sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM stock_inputs WHERE schema_id = $1 AND deleted = FALSE)
                         OR EXISTS (SELECT 1 FROM stock_pools WHERE schema_id = $1)
                         OR EXISTS (SELECT 1 FROM stock_policy_versions WHERE schema_id = $1 AND settings_id = $2) AS \"exists!\"",
                    schema_id,
                    id,
                ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?,
                tables::BINDINGS => sqlx::query_scalar!(
                    "SELECT EXISTS (SELECT 1 FROM stock_moves WHERE schema_id = $1 AND binding_id = $2) AS \"exists!\"",
                    schema_id,
                    id,
                ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?,
                _ => false,
            };
            if used {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-b6c9b443c6da",
                ));
            }
            if context.table.table_name == tables::BINDINGS {
                crate::capabilities::for_schema_on(&mut **tx, schema_id)
                    .await?
                    .guard_inventory_binding_removal(&mut **tx, schema_id, id)
                    .await?;
            }
        }
        return Ok(());
    }
    if context.mutation == RowMutation::Delete {
        return Ok(());
    }
    let id = record_id(context)?;
    let table = match context.table.table_name {
        tables::SETTINGS => tables::SETTINGS,
        tables::BINDINGS => tables::BINDINGS,
        _ => return Ok(()),
    };
    let table_id = context.table.table_definition_id;
    let source = table_source::load(&mut **tx, table_id).await?;
    let target = ResolvedTable::from_source(table_id, &source);
    let name_column = column_repo::by_table(&mut **tx, table_id)
        .await?
        .into_iter()
        .find(|column| column.physical_name == "name")
        .ok_or_else(|| crate::error::internal("Missing inventory configuration name column"))?;
    let name_column = TextColumn::resolve(&name_column, table_id)
        .map_err(|error| error.into_internal("inventory configuration name"))?;
    let name = typed_column::read_existing_cell(
        &mut **tx,
        &target,
        id,
        &name_column,
        RowVisibility::Any,
        RowLock::None,
    )
    .await?
    .ok_or_else(|| crate::error::internal("Missing inventory configuration name"))?;
    if name.trim().is_empty() || name.len() > 2048 || name.chars().any(char::is_control) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9aba3f33f196",
        ));
    }
    let actor = context
        .actor_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-19d37a41c05c"))?;
    let settings = Settings::load(&mut **tx, schema_id).await?;
    validate_connections(tx, &settings, context.table.profile_name).await?;
    if table == tables::SETTINGS {
        let snapshot = settings.snapshot();
        let previous: Option<Value> = sqlx::query_scalar!("SELECT snapshot FROM stock_policy_versions WHERE schema_id = $1 AND settings_id = $2 ORDER BY id DESC LIMIT 1", schema_id, id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let history: bool = sqlx::query_scalar!(
            "SELECT EXISTS (SELECT 1 FROM stock_pools WHERE schema_id = $1) AS \"exists!\"",
            schema_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if history {
            let previous = previous
                .as_ref()
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-e1dbea794330"))?;
            for field in [
                "currency",
                "costing_policy",
                "temporal_precision",
                "cutover",
            ] {
                if previous.get(field) != snapshot.get(field) {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-229b4abb7f00",
                    ));
                }
            }
            if settings.accounting_enabled
                && previous.get("accounting_enabled") != Some(&Value::Bool(true))
            {
                let valued: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM stock_pools WHERE schema_id = $1 AND active_calculation_id IS NOT NULL) AS \"exists!\"", schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
                if valued {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-16145735bb47",
                    ));
                }
            }
        }
        sqlx::query!(
            "INSERT INTO stock_policy_versions (schema_id, settings_id, source_revision, policy_version, fingerprint, snapshot, accepted_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            schema_id,
            id,
            context.revision,
            i64::from(super::engine::CALCULATION_POLICY_VERSION),
            fingerprint(&snapshot)?,
            snapshot,
            actor,
        ).execute(&mut **tx).await.map_err(crate::error::internal)?;
    } else {
        let binding = Binding::load(&mut **tx, schema_id, id).await?;
        authorize_binding_tables(tx, actor, &binding).await?;
        let fingerprint = binding.fingerprint()?;
        let history: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM stock_moves WHERE schema_id = $1 AND binding_id = $2) AS \"exists!\"", schema_id, id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if history {
            let previous: Option<String> = sqlx::query_scalar!("SELECT fingerprint FROM stock_input_versions WHERE schema_id = $1 AND binding_id = $2 ORDER BY id DESC LIMIT 1", schema_id, id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
            if previous.as_deref() != Some(fingerprint.as_str()) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-71895357d96a",
                ));
            }
        }
        if binding.enabled && binding.preflight_fingerprint.as_deref() != Some(fingerprint.as_str())
        {
            super::documents::preflight(tx, &binding).await?;
            sqlx::query!("UPDATE stock_inputs SET preflight_fingerprint = $1 WHERE schema_id = $2 AND id = $3", &fingerprint, schema_id, id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        if !binding.enabled && !history {
            sqlx::query!("UPDATE stock_inputs SET preflight_fingerprint = NULL WHERE schema_id = $1 AND id = $2 AND preflight_fingerprint IS NOT NULL", schema_id, id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        sqlx::query!(
            "INSERT INTO stock_input_versions (schema_id, binding_id, source_revision, fingerprint, snapshot, accepted_by)
             VALUES ($1, $2, $3, $4, $5, $6)",
            schema_id,
            id,
            context.revision,
            fingerprint,
            serde_json::to_value(&binding).map_err(crate::error::internal)?,
            actor,
        )
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    validate_bindings(&mut **tx, &settings).await
}

pub(super) async fn validate_bindings(
    connection: &mut PgConnection,
    settings: &Settings,
) -> Result<(), Status> {
    let ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT id FROM stock_inputs WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
        settings.schema_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut sources = std::collections::BTreeSet::new();
    let mut units = std::collections::BTreeMap::new();
    for id in ids {
        let binding = Binding::load(&mut *connection, settings.schema_id, id).await?;
        if binding.enabled
            && binding.preflight_fingerprint.as_deref() != Some(binding.fingerprint()?.as_str())
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-a2dd38e95598",
            ));
        }
        let kind = match settings.precision {
            TemporalPrecision::Date => ColumnKind::Date,
            TemporalPrecision::Instant => ColumnKind::Instant,
        };
        if binding.date.kind != kind {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ef6f31931d05",
            ));
        }
        let item_table = binding.item.target_table_id.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-69ee46563e85")
        })?;
        if units
            .insert(item_table, binding.units.base.clone())
            .is_some_and(|previous| previous != binding.units.base)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-8a476bde0f04",
            ));
        }
        if binding.enabled
            && binding.effect.moves_quantity()
            && !sources.insert(binding.source_table_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-79314f0157eb",
            ));
        }
    }
    Ok(())
}

async fn validate_connections(
    tx: &mut Transaction<'_, Postgres>,
    settings: &Settings,
    profile: &str,
) -> Result<(), Status> {
    if settings.accounting_enabled {
        let selected = crate::capabilities::for_profile_on(&mut **tx, profile).await?;
        if let Some(provider) = selected.inventory_accounting_provider()? {
            let currency = provider
                .inventory_accounting_currency(tx, settings.schema_id)
                .await?;
            if currency != settings.currency {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9e9061d4a93a",
                ));
            }
        }
    }
    if !settings.sales_enabled {
        let linked: bool = sqlx::query_scalar!("SELECT EXISTS (SELECT 1 FROM doc_allocations WHERE schema_id = $1 AND allocation_kind IN ('sales_invoice', 'sales_credit')) AS \"exists!\"", settings.schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if linked {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2fb52bf6b235",
            ));
        }
    }
    Ok(())
}

/// A workflow may only map tables its author can read.
async fn authorize_binding_tables(
    tx: &mut Transaction<'_, Postgres>,
    actor: uuid::Uuid,
    binding: &Binding,
) -> Result<(), Status> {
    let role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", actor)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-bb0bb8377cf2"))?;
    for table in std::iter::once(binding.source_table_id)
        .chain(binding.header_table_id)
        .chain(binding.item.target_table_id)
    {
        crate::auth::rbac::authorize_catalogue_read_on(&mut **tx, &role, table).await?;
    }
    Ok(())
}

fn record_id(context: &RowContext<'_, ()>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-87cd77aaef40"))
}

fn fingerprint(value: &Value) -> Result<String, Status> {
    Ok(crate::digest::sha256_hex(
        &serde_json::to_vec(value).map_err(crate::error::internal)?,
    ))
}
