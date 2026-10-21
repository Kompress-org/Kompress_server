use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac;
use crate::capabilities::contracts::OperationContext;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{money_from_decimal, parse_decimal_exact};

use super::binding::{Binding, Column, ColumnKind};
use super::calculation::{BindingDependency, SourceDependency};
use super::configuration;
use super::configuration_model::{AmountSemantics, BindingEffect, PostingTrigger};
use super::model::*;
use super::operation_model::{EventDraft, ManualRequest, OperationKind, PoolChange, PreparedEvent};
use super::operations;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum WarningRole {
    FailedDocument,
    QuantityRecord,
    SupportingEvidence,
    Configuration,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct WarningTarget {
    pub record: Option<RecordIdentity>,
    pub role: WarningRole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
pub(super) enum WarningReason {
    InvalidDocument,
    InvalidValuation,
    InsufficientStock,
    ExcessReturn,
    OpeningAfterStart,
    MappingChanged,
    InvalidMapping,
    InvalidSettings,
    SettingsCardinality,
    InvalidCurrency,
    InvalidStartDate,
    InvalidTemporalPrecision,
    InvalidCostingPolicy,
    InvalidClosurePolicy,
    InvalidQuantityMapping,
    QuantityMismatch,
    RefreshUnavailable,
    AccessDenied,
}

impl WarningReason {
    pub fn description(self) -> String {
        match self {
            Self::InvalidDocument => crate::i18n::text("server-aaaf17cfced0"),
            Self::InvalidValuation => crate::i18n::text("server-0729d864ff33"),
            Self::InsufficientStock => crate::i18n::text("server-c09472a4f0c5"),
            Self::ExcessReturn => crate::i18n::text("server-68be058ad289"),
            Self::OpeningAfterStart => crate::i18n::text("server-76bbcc4cfbee"),
            Self::MappingChanged => crate::i18n::text("server-5df4d523ee8b"),
            Self::InvalidMapping => crate::i18n::text("server-7293ea68ec89"),
            Self::SettingsCardinality => crate::i18n::text("server-9d437a9c7e9f"),
            Self::InvalidCurrency => crate::i18n::text("server-68e9d510c7d7"),
            Self::InvalidStartDate => crate::i18n::text("server-0c65392307bf"),
            Self::InvalidTemporalPrecision => crate::i18n::text("server-c48a08bf6502"),
            Self::InvalidCostingPolicy => crate::i18n::text("server-1248ad1b0cb9"),
            Self::InvalidClosurePolicy => crate::i18n::text("server-2a26c3868be7"),
            Self::InvalidSettings => crate::i18n::text("server-1b2ff3b794e6"),
            Self::InvalidQuantityMapping => crate::i18n::text("server-a71a3d499bf5"),
            Self::QuantityMismatch => crate::i18n::text("server-0b2b7e346116"),
            Self::RefreshUnavailable => crate::i18n::text("server-67329260e5a5"),
            Self::AccessDenied => crate::i18n::text("server-7b9e3053fd2a"),
        }
    }

    pub fn correction(self) -> String {
        match self {
            Self::InvalidValuation => crate::i18n::text("server-834cdde9db35"),
            Self::MappingChanged => crate::i18n::text("server-9091e21c2e4d"),
            Self::InvalidMapping => crate::i18n::text("server-de01cc3ac16e"),
            Self::InvalidSettings
            | Self::SettingsCardinality
            | Self::InvalidCurrency
            | Self::InvalidStartDate
            | Self::InvalidTemporalPrecision
            | Self::InvalidCostingPolicy
            | Self::InvalidClosurePolicy => crate::i18n::text("server-cd5ad5f25c0e"),
            Self::InvalidQuantityMapping => crate::i18n::text("server-42d4be6a5634"),
            Self::QuantityMismatch => crate::i18n::text("server-811dedb21231"),
            Self::RefreshUnavailable => crate::i18n::text("server-bcaeff5421b0"),
            Self::AccessDenied => crate::i18n::text("server-c69c659db653"),
            _ => crate::i18n::text("server-2c161c8b3e2e"),
        }
    }
}

impl From<super::engine::ReplayFailureReason> for WarningReason {
    fn from(reason: super::engine::ReplayFailureReason) -> Self {
        match reason {
            super::engine::ReplayFailureReason::InvalidValuation => Self::InvalidValuation,
            super::engine::ReplayFailureReason::InsufficientStock => Self::InsufficientStock,
            super::engine::ReplayFailureReason::ExcessReturn => Self::ExcessReturn,
        }
    }
}

#[derive(Debug)]
pub(super) struct RefreshFailure {
    pub status: Status,
    pub targets: Vec<WarningTarget>,
    pub reason: WarningReason,
}

impl From<Status> for RefreshFailure {
    fn from(status: Status) -> Self {
        let reason = match status.code() {
            tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => {
                WarningReason::AccessDenied
            }
            _ => WarningReason::RefreshUnavailable,
        };
        Self {
            status,
            targets: Vec::new(),
            reason,
        }
    }
}

impl From<RefreshFailure> for Status {
    fn from(failure: RefreshFailure) -> Self {
        failure.status
    }
}

impl RefreshFailure {
    pub fn document(mut self, line: RecordIdentity, header: Option<RecordIdentity>) -> Self {
        self.targets.push(WarningTarget {
            record: Some(line),
            role: WarningRole::FailedDocument,
        });
        if let Some(record) = header {
            self.targets.push(WarningTarget {
                record: Some(record),
                role: WarningRole::SupportingEvidence,
            });
        }
        if self.reason == WarningReason::RefreshUnavailable
            && matches!(
                self.status.code(),
                tonic::Code::InvalidArgument
                    | tonic::Code::FailedPrecondition
                    | tonic::Code::OutOfRange
            )
        {
            self.reason = WarningReason::InvalidDocument;
        }
        self
    }

    pub fn configuration(
        status: Status,
        reason: WarningReason,
        targets: Vec<WarningTarget>,
    ) -> Self {
        let mut failure = Self::from(status);
        if failure.reason != WarningReason::AccessDenied {
            failure.reason = reason;
        }
        failure.targets = targets;
        failure
    }
}

pub(super) async fn configuration_targets(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: &str,
    record_ids: &[i64],
) -> Result<Vec<WarningTarget>, Status> {
    let table_id: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE",
    ).bind(schema).bind(table).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(record_ids
        .iter()
        .map(|row_id| WarningTarget {
            record: table_id.map(|table_id| RecordIdentity {
                table_id,
                row_id: *row_id,
            }),
            role: WarningRole::Configuration,
        })
        .collect())
}

pub(super) async fn settings_targets(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<Vec<WarningTarget>, Status> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM inventory_settings WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
    )
    .bind(schema)
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    configuration_targets(tx, schema, super::tables::SETTINGS, &ids).await
}

pub(super) fn source_targets(source: &SourceEvidence, role: WarningRole) -> Vec<WarningTarget> {
    let mut targets = vec![WarningTarget {
        record: Some(source.line.source),
        role,
    }];
    if let Some(header) = &source.header {
        targets.push(WarningTarget {
            record: Some(header.source),
            role: WarningRole::SupportingEvidence,
        });
    }
    targets
}

pub(super) async fn event_targets(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    event: EventId,
    role: WarningRole,
) -> Result<Vec<WarningTarget>, Status> {
    let saved: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT COALESCE((SELECT evidence->'source' FROM inventory_movement_revisions WHERE event_id = event.id ORDER BY id DESC LIMIT 1), source_snapshot->'source')
         FROM inventory_events event WHERE schema_id = $1 AND id = $2",
    ).bind(schema).bind(event.0).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let source: Option<SourceEvidence> = saved
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)?
        .flatten();
    Ok(source
        .as_ref()
        .map(|source| source_targets(source, role))
        .unwrap_or_default())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceEvidence {
    pub binding: BindingDependency,
    pub line: SourceDependency,
    pub header: Option<SourceDependency>,
    pub fields: BTreeMap<String, Option<String>>,
    pub header_fields: BTreeMap<String, Option<String>>,
}

pub(super) fn source_dependencies(events: &[PreparedEvent]) -> Vec<SourceDependency> {
    let mut dependencies = BTreeMap::new();
    for source in events.iter().filter_map(|event| event.source.as_ref()) {
        for record in std::iter::once(&source.line).chain(source.header.iter()) {
            dependencies.insert(record.source, record.clone());
        }
    }
    dependencies.into_values().collect()
}

pub(super) fn binding_dependencies(events: &[PreparedEvent]) -> Vec<BindingDependency> {
    events
        .iter()
        .filter_map(|event| event.source.as_ref())
        .map(|source| (source.binding.binding_id, source.binding.clone()))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect()
}

fn columns(binding: &Binding, table: i64) -> Vec<&Column> {
    [&binding.item, &binding.quantity, &binding.date]
        .into_iter()
        .chain(binding.header_link.iter())
        .chain(binding.location.iter())
        .chain(binding.destination.iter())
        .chain(binding.amount.iter())
        .chain(binding.original.iter())
        .chain(binding.posting.iter())
        .chain(binding.owned.iter())
        .chain(binding.provisional.iter())
        .chain(binding.estimate_reason.iter())
        .chain(binding.estimate_date.iter())
        .chain(binding.accounting_date.iter())
        .filter(|column| column.table_id == table)
        .collect()
}

enum FieldValue {
    Text(String),
    Temporal(EffectiveTime),
}

impl FieldValue {
    fn text(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            Self::Temporal(_) => None,
        }
    }

    fn snapshot(&self) -> String {
        match self {
            Self::Text(value) => value.clone(),
            Self::Temporal(value) => value.to_string(),
        }
    }
}

struct Record {
    dependency: SourceDependency,
    fields: PhysicalRow<Option<FieldValue>>,
}

impl Record {
    fn field(&self, column: &Column) -> Result<&FieldValue, Status> {
        self.fields
            .get(&column.physical)
            .and_then(|value| value.as_ref())
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-7fad08d43d6d",
                    &[
                        ("v0", format!("{}", column.id)),
                        ("v1", format!("{}", self.dependency.source.row_id)),
                    ],
                )
            })
    }

    fn value(&self, column: &Column) -> Result<&str, Status> {
        self.field(column)?
            .text()
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-4e51dc398d77"))
    }

    fn snapshot(&self) -> BTreeMap<String, Option<String>> {
        self.fields
            .iter()
            .map(|(key, value)| (key.clone(), value.as_ref().map(FieldValue::snapshot)))
            .collect()
    }
}

async fn load_record(
    tx: &mut Transaction<'_, Postgres>,
    binding: &Binding,
    table: i64,
    id: i64,
) -> Result<Record, Status> {
    use crate::tables_data::{SourceFieldKind, SourceFieldValue};
    let fields = columns(binding, table)
        .into_iter()
        .map(|column| {
            let kind = match column.kind {
                ColumnKind::Date => SourceFieldKind::Date,
                ColumnKind::Instant => SourceFieldKind::Instant,
                // Read as money so the evidence spells equal amounts alike.
                ColumnKind::Money => {
                    SourceFieldKind::Money(column.currency.clone().ok_or_else(|| {
                        crate::error::internal("An inventory money column has no currency")
                    })?)
                }
                _ => SourceFieldKind::Text,
            };
            Ok((column.physical.clone(), kind))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let row = crate::tables_data::read_source_record(&mut **tx, table, id, &fields).await?;
    let fields = row
        .fields
        .into_iter()
        .map(|(name, value)| {
            (
                name,
                value.map(|value| match value {
                    SourceFieldValue::Text(value) => FieldValue::Text(value),
                    SourceFieldValue::Date(value) => {
                        FieldValue::Temporal(EffectiveTime::Date(value))
                    }
                    SourceFieldValue::Instant(value) => {
                        FieldValue::Temporal(EffectiveTime::Instant(value))
                    }
                }),
            )
        })
        .collect();
    Ok(Record {
        dependency: SourceDependency {
            source: RecordIdentity {
                table_id: table,
                row_id: id,
            },
            revision: row.revision,
            deleted: row.deleted,
        },
        fields: PhysicalRow::from_storage(fields),
    })
}

fn identity(record: &Record, column: &Column) -> Result<RecordIdentity, Status> {
    let row_id = record
        .value(column)?
        .parse::<i64>()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-fdfbca874191"))?;
    if row_id <= 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-fdfbca874191",
        ));
    }
    Ok(RecordIdentity {
        table_id: column
            .target_table_id
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-2507586ec120"))?,
        row_id,
    })
}

fn value<'a>(
    line: &'a Record,
    header: Option<&'a Record>,
    column: &Column,
) -> Result<&'a str, Status> {
    if column.table_id == line.dependency.source.table_id {
        line.value(column)
    } else {
        header
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-30c1db22915f")
            })?
            .value(column)
    }
}

fn temporal(
    line: &Record,
    header: Option<&Record>,
    column: &Column,
) -> Result<EffectiveTime, Status> {
    let record = if column.table_id == line.dependency.source.table_id {
        line
    } else {
        header.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-30c1db22915f")
        })?
    };
    match record.field(column)? {
        FieldValue::Temporal(value) => Ok(*value),
        _ => Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-4cd494c75cce",
        )),
    }
}

fn date(
    line: &Record,
    header: Option<&Record>,
    column: &Column,
) -> Result<jiff::civil::Date, Status> {
    match temporal(line, header, column)? {
        EffectiveTime::Date(date) => Ok(date),
        _ => Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-5c60fc16b4c0",
        )),
    }
}

fn flag(record: &Record, column: &Column) -> Result<bool, Status> {
    match record
        .fields
        .get(&column.physical)
        .and_then(|value| value.as_ref())
        .and_then(FieldValue::text)
    {
        Some("true") => Ok(true),
        None | Some("false") => Ok(false),
        _ => Err(crate::i18n::status(
            tonic::Code::DataLoss,
            "server-59fe78943e59",
        )),
    }
}

fn unchanged(
    binding: &Binding,
    table: i64,
    saved: &BTreeMap<String, Option<String>>,
    current: &Record,
) -> bool {
    columns(binding, table)
        .iter()
        .all(|column| unchanged_column(column, saved, current))
}

fn unchanged_column(
    column: &Column,
    saved: &BTreeMap<String, Option<String>>,
    current: &Record,
) -> bool {
    let before = saved
        .get(&column.physical)
        .and_then(|value| value.as_deref());
    let after = current
        .fields
        .get(&column.physical)
        .and_then(|value| value.as_ref())
        .map(FieldValue::snapshot);
    let after = after.as_deref();
    if before == after {
        return true;
    }
    match (column.kind, before, after) {
        (ColumnKind::Decimal | ColumnKind::Money, Some(before), Some(after)) => {
            matches!((parse_decimal_exact(before), parse_decimal_exact(after)), (Ok(a), Ok(b)) if a == b)
        }
        _ => false,
    }
}

fn receipt_cost_unchanged(
    binding: &Binding,
    saved: &SourceEvidence,
    line: &Record,
    header: Option<&Record>,
) -> bool {
    std::iter::once(&binding.quantity)
        .chain(binding.amount.iter())
        .chain(binding.provisional.iter())
        .chain(binding.estimate_reason.iter())
        .chain(binding.estimate_date.iter())
        .all(|column| {
            if column.table_id == line.dependency.source.table_id {
                unchanged_column(column, &saved.fields, line)
            } else {
                header.is_some_and(|header| unchanged_column(column, &saved.header_fields, header))
            }
        })
}

pub(super) async fn preflight(
    tx: &mut Transaction<'_, Postgres>,
    binding: &Binding,
) -> Result<(), Status> {
    if !matches!(
        binding.effect,
        BindingEffect::Opening
            | BindingEffect::Receipt
            | BindingEffect::Delivery
            | BindingEffect::Scrap
            | BindingEffect::CustomerReturn
            | BindingEffect::SupplierReturn
            | BindingEffect::Transfer
            | BindingEffect::Dispatch
            | BindingEffect::Arrival
            | BindingEffect::StockCount
    ) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8ff861728517",
        ));
    }
    for table in std::iter::once(binding.source_table_id).chain(binding.header_table_id) {
        let kind: crate::table_definition::managed_table::ManagedTableKind =
            sqlx::query_scalar("SELECT table_kind FROM table_definitions WHERE id = $1")
                .bind(table)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if kind != crate::table_definition::managed_table::ManagedTableKind::Dynamic {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-6af82c065bce",
            ));
        }
    }
    Ok(())
}

async fn derive_line(
    tx: &mut Transaction<'_, Postgres>,
    actor: &OperationContext<'_>,
    binding: &Binding,
    line: &Record,
    header: Option<&Record>,
    accepted_revision_id: i64,
    fingerprint: &str,
    counted_locations: &mut BTreeSet<(i64, Location, RecordIdentity)>,
    planned: &BTreeMap<i64, PoolChange>,
    sources: &BTreeMap<String, SourceEvidence>,
    unprocessed: &BTreeSet<EventId>,
) -> Result<(i64, EventDraft, SourceEvidence), RefreshFailure> {
    if let Some(owned) = &binding.owned {
        if value(&line, header, owned)? != "true" {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-858c157a99d3",
            )
            .into());
        }
    }
    let item = identity(&line, &binding.item)?;
    let (pool_id, currency, active): (i64, String, Option<i64>) = sqlx::query_as("SELECT id, currency, active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND item_table_id = $2 AND item_row_id = $3 AND base_unit = $4")
        .bind(binding.schema_id).bind(item.table_id).bind(item.row_id).bind(&binding.units.base).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-9829e133b25a", &[("v0", format!("{}", item.row_id))]))?;
    let quantity = binding.units.convert(
        parse_decimal_exact(line.value(&binding.quantity)?).map_err(Status::invalid_argument)?,
    )?;
    let source_time = temporal(&line, header, &binding.date)?;
    let opening = binding.effect == BindingEffect::Opening;
    let effective = if opening {
        let cutover = configuration::Settings::load(&mut **tx, binding.schema_id)
            .await?
            .cutover;
        if !source_time.same_precision(cutover) || source_time > cutover {
            return Err(RefreshFailure {
                status: crate::i18n::status(tonic::Code::InvalidArgument, "server-04772b030ee7"),
                targets: Vec::new(),
                reason: WarningReason::OpeningAfterStart,
            });
        }
        cutover
    } else {
        source_time
    };
    let location = location(binding.location.as_ref(), &line, header)?;
    let source_sequence =
        u64::try_from(line.dependency.source.row_id).map_err(crate::error::internal)?;
    let sequence = if opening { 0 } else { source_sequence };
    let original = if let Some(column) = &binding.original {
        let original = identity(&line, column)?;
        rbac::authorize_catalogue_read_on(&mut **tx, actor.role, original.table_id).await?;
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4 ORDER BY id")
            .bind(binding.schema_id).bind(pool_id).bind(original.table_id).bind(original.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        let active_events = match active {
            Some(active) => super::calculation::load(&mut **tx, binding.schema_id, pool_id, active)
                .await?
                .snapshot
                .inputs()
                .events()
                .iter()
                .map(|event| event.id.0)
                .collect::<BTreeSet<_>>(),
            None => BTreeSet::new(),
        };
        let change = planned.get(&pool_id);
        let mut ids: Vec<_> = ids
            .into_iter()
            .filter(|id| {
                active_events.contains(id)
                    && !change.is_some_and(|change| {
                        change.corrections.iter().any(|correction| {
                            correction.event.0 == *id
                                && matches!(
                                    correction.change,
                                    super::operation_model::MovementChange::Void
                                )
                        })
                    })
            })
            .collect();
        if let Some(change) = change {
            for draft in &change.events {
                if draft
                    .external_identity
                    .as_ref()
                    .and_then(|key| sources.get(key))
                    .is_some_and(|source| source.line.source == original)
                {
                    ids.push(
                        draft
                            .reserved_id
                            .ok_or_else(|| {
                                crate::i18n::status(tonic::Code::DataLoss, "server-a15e709cbce5")
                            })?
                            .0,
                    );
                }
            }
        }
        let [id] = ids.as_slice() else {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-317a6e146fc7",
            )
            .into());
        };
        Some(EventId(*id))
    } else {
        None
    };
    let movement = match binding.effect {
        BindingEffect::Opening => Movement::Opening {
            location,
            portions: vec![CostPortion {
                quantity,
                total: accepted_cost(binding, &line, &currency, quantity)?,
                finality: finality(binding, &line, header)?,
            }],
            acquisition_order: EffectiveOrder {
                time: source_time,
                sequence: if source_time == effective {
                    0
                } else {
                    source_sequence
                },
                event: EventId(0),
            },
            mode: OpeningMode::AttachExistingQuantity,
        },
        BindingEffect::Receipt => {
            let total = accepted_cost(binding, &line, &currency, quantity)?;
            Movement::Receipt {
                location,
                portions: vec![CostPortion {
                    quantity,
                    total,
                    finality: finality(binding, &line, header)?,
                }],
            }
        }
        BindingEffect::StockCount => {
            if !counted_locations.insert((
                pool_id,
                location,
                header.unwrap_or(line).dependency.source,
            )) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-e249541be01b",
                )
                .into());
            }
            let before = count_balance(
                tx,
                binding.schema_id,
                pool_id,
                active,
                effective,
                sequence,
                location,
                line.dependency.source,
                planned.get(&pool_id),
                sources,
                unprocessed,
                actor.role,
            )
            .await?;
            let surplus = if quantity > before {
                let difference = super::allocation::subtract(quantity, before)?;
                Some(CostPortion {
                    quantity: difference,
                    total: accepted_cost(binding, &line, &currency, difference)?,
                    finality: CostFinality::Final,
                })
            } else {
                if let Some(amount) = &binding.amount {
                    if line
                        .fields
                        .get(&amount.physical)
                        .and_then(|value| value.as_ref())
                        .and_then(FieldValue::text)
                        .is_some_and(|value| !value.is_empty())
                    {
                        return Err(crate::i18n::status(
                            tonic::Code::InvalidArgument,
                            "server-268832f0f3bf",
                        )
                        .into());
                    }
                }
                None
            };
            Movement::StockCount {
                location,
                counted: quantity,
                surplus,
            }
        }
        BindingEffect::Delivery | BindingEffect::Scrap => Movement::Issue {
            location,
            quantity,
            kind: if binding.effect == BindingEffect::Delivery {
                OutgoingKind::Delivery
            } else {
                OutgoingKind::Scrap
            },
        },
        BindingEffect::CustomerReturn => Movement::CustomerReturn {
            location,
            quantity,
            issue: require_original(original)?,
        },
        BindingEffect::SupplierReturn => Movement::SupplierReturn {
            location,
            quantity,
            receipt: require_original(original)?,
            policy: SupplierReturnPolicy::OriginalReceiptAvailableCost,
        },
        BindingEffect::Transfer => Movement::Transfer {
            from: location,
            to: location_value(binding.destination.as_ref(), &line, header)?,
            quantity,
        },
        BindingEffect::Dispatch => Movement::Dispatch {
            from: location,
            to: location_value(binding.destination.as_ref(), &line, header)?,
            quantity,
        },
        BindingEffect::Arrival => Movement::Arrival {
            dispatch: require_original(original)?,
            quantity,
        },
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-01e2b0bec2bb",
            )
            .into());
        }
    };
    let key = format!(
        "document:{}:{}:{}:{}",
        binding.id,
        binding.source_table_id,
        line.dependency.source.row_id,
        line.dependency.revision
    );
    let evidence = SourceEvidence {
        binding: BindingDependency {
            binding_id: binding.id,
            accepted_revision_id,
            fingerprint: fingerprint.to_owned(),
        },
        line: line.dependency.clone(),
        header: header.map(|record| record.dependency.clone()),
        fields: line.snapshot(),
        header_fields: header.map(Record::snapshot).unwrap_or_default(),
    };
    let draft = EventDraft {
        reserved_id: None,
        replaces: None,
        effective,
        sequence,
        movement,
        external_identity: Some(key),
        accounting_date: binding
            .accounting_date
            .as_ref()
            .map(|column| date(&line, header, column).map(super::accounting::BusinessDate))
            .transpose()?,
    };
    Ok((pool_id, draft, evidence))
}

fn require_original(original: Option<EventId>) -> Result<EventId, Status> {
    original
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-67587f1c60ac"))
}

fn accepted_cost(
    binding: &Binding,
    line: &Record,
    currency: &str,
    base_quantity: rust_decimal::Decimal,
) -> Result<crate::column_types::money::IsoMoney, Status> {
    let column = binding.amount.as_ref().ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-61e422e63b76")
    })?;
    if column.currency.as_deref() != Some(currency) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-5974caf2422a",
        ));
    }
    let amount = money_from_decimal(
        parse_decimal_exact(line.value(column)?).map_err(Status::invalid_argument)?,
        currency,
    )
    .map_err(Status::invalid_argument)?;
    match binding.amount_semantics {
        AmountSemantics::LineTotal => Ok(amount),
        AmountSemantics::UnitCost => Ok(amount
            .mul(base_quantity)
            .map_err(crate::error::money)?
            .mul(binding.units.denominator)
            .map_err(crate::error::money)?
            .div(binding.units.numerator)
            .map_err(crate::error::money)?
            .round(amount.currency().exponent, rusty_money::Round::HalfUp)),
    }
}

async fn count_balance(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    pool: i64,
    active: Option<i64>,
    effective: EffectiveTime,
    sequence: u64,
    location: Location,
    source_line: RecordIdentity,
    planned: Option<&PoolChange>,
    sources: &BTreeMap<String, SourceEvidence>,
    unprocessed: &BTreeSet<EventId>,
    role: &str,
) -> Result<rust_decimal::Decimal, RefreshFailure> {
    let inputs = match active {
        Some(active) => {
            let calculation = super::calculation::load(&mut **tx, schema, pool, active).await?;
            calculation.snapshot.verify()?;
            calculation.snapshot.inputs().clone()
        }
        None => super::snapshot::Inputs::new(
            operations::load_pool(tx, schema, pool, role).await?.0,
            vec![],
            vec![],
        ),
    };
    let replaced: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4")
        .bind(schema).bind(pool).bind(source_line.table_id).bind(source_line.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut events = inputs.events().to_vec();
    let mut costs = inputs.cost_revisions().to_vec();
    if let Some(planned) = planned {
        super::movement_corrections::revise(active, &mut events, &mut costs, &planned.corrections)?;
        for draft in &planned.events {
            let id = draft
                .reserved_id
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-a15e709cbce5"))?;
            events.push(Event {
                id,
                order: EffectiveOrder {
                    time: draft.effective,
                    sequence: draft.sequence,
                    event: id,
                },
                movement: draft.movement.clone(),
            });
        }
    }
    events.retain(|event| {
        !replaced.contains(&event.id.0)
            && !unprocessed.contains(&event.id)
            && (event.order.time, event.order.sequence) <= (effective, sequence)
    });
    let ids: BTreeSet<_> = events.iter().map(|event| event.id).collect();
    costs.retain(|cost| ids.contains(&cost.receipt));
    let before = match super::snapshot::Inputs::new(inputs.pool().clone(), events, costs)
        .evaluate_attributed()
    {
        Ok(result) => result,
        Err(error) => {
            let mut targets = Vec::new();
            if let Some(event) = error.event {
                let pending_source = planned
                    .and_then(|plan| {
                        plan.events
                            .iter()
                            .find(|draft| draft.reserved_id == Some(event))
                    })
                    .and_then(|draft| draft.external_identity.as_ref())
                    .and_then(|identity| sources.get(identity))
                    .or_else(|| sources.get(&format!("correction:{}", event.0)));
                targets = match pending_source {
                    Some(source) => source_targets(source, WarningRole::FailedDocument),
                    None => event_targets(tx, schema, event, WarningRole::FailedDocument).await?,
                };
            }
            return Err(RefreshFailure {
                status: error.status,
                targets,
                reason: error.reason.into(),
            });
        }
    };
    Ok(before.physical.get(&location).copied().unwrap_or_default())
}

fn finality(
    binding: &Binding,
    line: &Record,
    header: Option<&Record>,
) -> Result<CostFinality, Status> {
    let Some(column) = &binding.provisional else {
        return Ok(CostFinality::Final);
    };
    match value(line, header, column)? {
        "false" => Ok(CostFinality::Final),
        "true" => {
            let reason = binding.estimate_reason.as_ref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-b71307f41058")
            })?;
            let estimate_date = binding.estimate_date.as_ref().ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-cac2afa81930")
            })?;
            let reason = value(line, header, reason)?;
            if reason.trim().is_empty()
                || reason.len() > 2048
                || reason.chars().any(char::is_control)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1bc337383407",
                ));
            }
            Ok(CostFinality::Provisional {
                reason: reason.to_owned(),
                estimated_on: date(line, header, estimate_date)?,
            })
        }
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9b0091f6dca0",
        )),
    }
}

fn location(
    column: Option<&Column>,
    line: &Record,
    header: Option<&Record>,
) -> Result<Location, Status> {
    match column {
        None => Ok(Location::Unlocated),
        Some(column) => {
            let record = if column.table_id == line.dependency.source.table_id {
                line
            } else {
                header.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-7b96a0f694f1")
                })?
            };
            Ok(Location::Site(identity(record, column)?))
        }
    }
}

fn location_value(
    column: Option<&Column>,
    line: &Record,
    header: Option<&Record>,
) -> Result<Location, Status> {
    if column.is_none() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-c872b1505f03",
        ));
    }
    location(column, line, header)
}

fn evidence(
    binding: &Binding,
    revision: i64,
    fingerprint: &str,
    line: &Record,
    header: Option<&Record>,
) -> SourceEvidence {
    SourceEvidence {
        binding: BindingDependency {
            binding_id: binding.id,
            accepted_revision_id: revision,
            fingerprint: fingerprint.to_owned(),
        },
        line: line.dependency.clone(),
        header: header.map(|record| record.dependency.clone()),
        fields: line.snapshot(),
        header_fields: header.map(Record::snapshot).unwrap_or_default(),
    }
}

async fn active_source(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    binding: i64,
    source: RecordIdentity,
) -> Result<Option<(i64, i64, Event, SourceEvidence)>, Status> {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT event.id, event.pool_id FROM inventory_events event WHERE event.schema_id = $1 AND event.binding_id = $2 AND event.source_table_id = $3 AND event.source_row_id = $4 ORDER BY event.id DESC",
    ).bind(schema).bind(binding).bind(source.table_id).bind(source.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut found = None;
    for (id, pool) in rows {
        let active: Option<i64> = sqlx::query_scalar(
            "SELECT active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema)
        .bind(pool)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let Some(active) = active else {
            continue;
        };
        let calculation = super::calculation::load(&mut **tx, schema, pool, active).await?;
        let Some(event) = calculation
            .snapshot
            .inputs()
            .events()
            .iter()
            .find(|event| event.id.0 == id)
        else {
            continue;
        };
        let saved: serde_json::Value = sqlx::query_scalar(
            "SELECT COALESCE((SELECT evidence->'source' FROM inventory_movement_revisions WHERE event_id = event.id ORDER BY id DESC LIMIT 1), source_snapshot->'source') FROM inventory_events event WHERE id = $1 AND schema_id = $2",
        ).bind(id).bind(schema).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if found.is_some() {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-315e09cec906",
            ));
        }
        let mut event = event.clone();
        if let Some(revision) = calculation
            .snapshot
            .inputs()
            .cost_revisions()
            .iter()
            .rev()
            .find(|revision| revision.receipt == event.id)
        {
            if let Movement::Receipt { portions, .. } = &mut event.movement {
                *portions = revision.portions.clone();
            }
        }
        found = Some((
            pool,
            active,
            event,
            serde_json::from_value(saved).map_err(crate::error::internal)?,
        ));
    }
    Ok(found)
}

pub(super) async fn refresh_sources(
    tx: &mut Transaction<'_, Postgres>,
    actor: &OperationContext<'_>,
    schema: i64,
) -> Result<(), RefreshFailure> {
    let mut current_line = None;
    let mut current_header = None;
    let result = async {
    use super::operation_model::{MovementChange, MovementCorrection};
    let bindings: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT id, source_table_id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE ORDER BY id",
    ).bind(schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut work = Vec::new();
    for (binding_id, table) in bindings {
        let targets = configuration_targets(tx, schema, super::tables::BINDINGS, &[binding_id]).await?;
        let binding = Binding::load(&mut **tx, schema, binding_id).await
            .map_err(|status| RefreshFailure::configuration(status, WarningReason::InvalidMapping, targets.clone()))?;
        let fingerprint = binding.fingerprint()
            .map_err(|status| RefreshFailure::configuration(status, WarningReason::InvalidMapping, targets.clone()))?;
        if binding.enabled && binding.preflight_fingerprint.as_deref() != Some(fingerprint.as_str()) {
            return Err(RefreshFailure::configuration(crate::i18n::status(tonic::Code::FailedPrecondition, "server-f953ba5ecc1e"), WarningReason::MappingChanged, targets));
        }
        rbac::authorize_catalogue_read_on(&mut **tx, actor.role, table).await?;
        for id in crate::tables_data::source_record_ids(&mut **tx, table).await? {
            work.push((id, binding.clone(), fingerprint.clone()));
        }
    }
    let cutover = configuration::Settings::load(&mut **tx, schema).await?.cutover;
    let mut pools: BTreeMap<i64, PoolChange> = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut counted = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut pending = Vec::new();
    for (id, binding, fingerprint) in work {
        let binding_id = binding.id;
        current_line = None;
        current_header = None;
        for source in std::iter::once(binding.source_table_id).chain(binding.header_table_id) {
            rbac::authorize_catalogue_read_on(&mut **tx, actor.role, source).await?;
        }
        let revision: i64 = sqlx::query_scalar("SELECT id FROM inventory_binding_revisions WHERE schema_id = $1 AND binding_id = $2 AND fingerprint = $3 ORDER BY id DESC LIMIT 1")
            .bind(schema).bind(binding.id).bind(&fingerprint).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let ids = vec![id];
        for line_id in ids {
            if !visited.insert((binding_id, line_id)) { continue; }
            current_line = Some(RecordIdentity { table_id: binding.source_table_id, row_id: line_id });
            current_header = None;
            let line = load_record(tx, &binding, binding.source_table_id, line_id).await?;
            let header = match &binding.header_link {
                Some(link) => {
                    let identity = identity(&line, link)?;
                    current_header = Some(identity);
                    Some(load_record(tx, &binding, identity.table_id, identity.row_id).await?)
                }
                None => None,
            };
            let old = active_source(tx, schema, binding.id, line.dependency.source).await?;
            if !binding.enabled && old.is_none() { continue; }
            let contributes = match binding.trigger {
                PostingTrigger::RowWrite => true,
                PostingTrigger::BooleanTransition => flag(header.as_ref().unwrap_or(&line), binding.posting.as_ref().ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-7979a24d7802"))?)?,
                PostingTrigger::QuantityContribution => crate::quantity_ledger::has_source_contribution(
                    &mut **tx, binding.source_table_id, line_id,
                    header.as_ref().map(|row| (row.dependency.source.table_id, row.dependency.source.row_id)),
                ).await?,
            };
            let active = binding.enabled && !line.dependency.deleted && !header.as_ref().is_some_and(|row| row.dependency.deleted) && contributes;
            if let Some((_, _, _, saved)) = &old {
                if active && unchanged(&binding, binding.source_table_id, &saved.fields, &line)
                    && header.as_ref().map(|row| row.dependency.source) == saved.header.as_ref().map(|row| row.source)
                    && header.as_ref().is_none_or(|row| unchanged(&binding, row.dependency.source.table_id, &saved.header_fields, row)) {
                    continue;
                }
            }
            if !active && old.is_none() { continue; }
            let effective = if active && binding.effect == BindingEffect::Opening { cutover }
            else if active { temporal(&line, header.as_ref(), &binding.date)? } else {
                old.as_ref().ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-50962209fe05"))?.2.order.time
            };
            if old.is_none() && effective < cutover { continue; }
            pending.push((effective, line_id, binding.clone(), line, header, old, revision, fingerprint.clone(), active));
        }
    }
    pending.sort_by_key(|(effective, line, binding, ..)| (*effective, binding.effect != BindingEffect::Opening, *line, binding.id));
    let mut unprocessed: BTreeSet<_> = pending.iter().filter_map(|(_, _, _, _, _, old, ..)| old.as_ref().map(|(_, _, event, _)| event.id)).collect();
    for (_, _, binding, line, header, old, revision, fingerprint, active) in pending {
        current_line = Some(line.dependency.source);
        current_header = header.as_ref().map(|record| record.dependency.source);
        if let Some((_, _, event, _)) = &old { unprocessed.remove(&event.id); }
        let source = evidence(&binding, revision, &fingerprint, &line, header.as_ref());
        let mut proposed = if active {
            Some(derive_line(tx, &actor, &binding, &line, header.as_ref(), revision, &fingerprint, &mut counted, &pools, &sources, &unprocessed).await?)
        } else { None };
        if let (Some((old_pool, _, old_event, saved)), Some((pool, draft, _))) = (&old, &mut proposed) {
            if old_pool != pool && receipt_cost_unchanged(&binding, saved, &line, header.as_ref()) {
                if let (Movement::Receipt { portions: before, .. }, Movement::Receipt { portions: after, .. }) = (&old_event.movement, &mut draft.movement) { *after = before.clone(); }
            }
        }
        match (old, proposed) {
            (Some((old_pool, calculation, event, saved)), Some((pool, mut draft, source))) if old_pool == pool => {
                draft.external_identity = None;
                let change = match &draft.movement {
                    Movement::Receipt { location, .. } if receipt_cost_unchanged(&binding, &saved, &line, header.as_ref()) =>
                        MovementChange::AmendReceiptDetails { effective: draft.effective, location: *location, accounting_date: draft.accounting_date },
                    _ => MovementChange::Replace { replacement: draft },
                };
                sources.insert(format!("correction:{}", event.id.0), source);
                pools.entry(pool).or_insert_with(|| PoolChange { pool_id: pool, events: vec![], costs: vec![], corrections: vec![] })
                    .corrections.push(MovementCorrection { event: event.id, expected_calculation: calculation, change });
            }
            (old, proposed) => {
                let replaces = if let Some((pool, calculation, event, _)) = old {
                    sources.insert(format!("correction:{}", event.id.0), source);
                    pools.entry(pool).or_insert_with(|| PoolChange { pool_id: pool, events: vec![], costs: vec![], corrections: vec![] })
                        .corrections.push(MovementCorrection { event: event.id, expected_calculation: calculation, change: MovementChange::Void });
                    Some(event.id)
                } else { None };
                if let Some((pool, mut draft, source)) = proposed {
                    draft.replaces = replaces;
                    draft.reserved_id = Some(EventId(sqlx::query_scalar("SELECT nextval(pg_get_serial_sequence('inventory_events', 'id'))")
                        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?));
                    sources.insert(draft.external_identity.clone().ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-c116d6edadc0"))?, source);
                    pools.entry(pool).or_insert_with(|| PoolChange { pool_id: pool, events: vec![], costs: vec![], corrections: vec![] }).events.push(draft);
                }
            }
        }
    }
    current_line = None;
    current_header = None;
    let pool_ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_pools WHERE schema_id = $1 ORDER BY id")
        .bind(schema).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for pool_id in pool_ids {
        pools.entry(pool_id).or_insert_with(|| PoolChange { pool_id, events: Vec::new(), costs: Vec::new(), corrections: Vec::new() });
    }
    if pools.is_empty() { return Ok(()); }
    let request = ManualRequest { kind: OperationKind::CorrectMovements, reason: "Refresh inventory".into(), pools: pools.into_values().collect(), accounting: None };
    let preview = operations::prepare_document_on(tx, actor, Uuid::new_v4(), request, &sources, Vec::new()).await?;
    operations::apply_on(tx, actor, preview.operation_id, &preview.fingerprint).await?;
    Ok::<(), RefreshFailure>(())
    }.await;
    result.map_err(|error| {
        if error.targets.is_empty()
            && !matches!(
                error.reason,
                WarningReason::InvalidValuation
                    | WarningReason::InsufficientStock
                    | WarningReason::ExcessReturn
            )
        {
            if let Some(line) = current_line {
                return error.document(line, current_header);
            }
        }
        error
    })
}
