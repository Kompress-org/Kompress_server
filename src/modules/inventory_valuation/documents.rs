use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::komp_ac::table_definition::MoneyRounding;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac;
use crate::capabilities::contracts::{OperationContext, RowContext, RowMutation, RowPhase};
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source::{self, quote};
use crate::column_types::money::{MoneyCalculation, money_from_decimal, parse_decimal_exact};

use super::binding::{Binding, Column, ColumnKind};
use super::calculation::{BindingDependency, SourceDependency};
use super::configuration;
use super::configuration_model::{AmountSemantics, BindingEffect, PostingTrigger};
use super::model::*;
use super::operation_model::{EventDraft, ManualRequest, OperationKind, PoolChange, PreparedEvent};
use super::operations;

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
                Status::failed_precondition(format!(
                    "Enter the inventory value for column {} on record {}",
                    column.id, self.dependency.source.row_id
                ))
            })
    }

    fn value(&self, column: &Column) -> Result<&str, Status> {
        self.field(column)?.text().ok_or_else(|| Status::data_loss("Expected a non-temporal inventory field"))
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
    let source = table_source::load(&mut **tx, table).await?;
    let fields = columns(binding, table);
    let mut select = vec!["row_revision".to_owned()];
    for column in &fields {
        let name = quote(&column.physical);
        select.push(match column.kind {
            ColumnKind::Date | ColumnKind::Instant => name,
            _ => format!("{name}::TEXT AS {name}"),
        });
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {} AND deleted = FALSE FOR SHARE NOWAIT",
        select.join(", "),
        source.physical_relation(),
        source.scope_predicate()
    )))
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(operations::lock_error)?
    .ok_or_else(|| {
        Status::failed_precondition("Inventory document or line is deleted or unavailable")
    })?;
    let mut values = HashMap::new();
    for column in fields {
        let value = match column.kind {
            ColumnKind::Date => row.try_get::<Option<jiff_sqlx::Date>, _>(column.physical.as_str())
                .map(|value| value.map(|date| FieldValue::Temporal(EffectiveTime::Date(date.to_jiff())))),
            ColumnKind::Instant => row.try_get::<Option<jiff_sqlx::Timestamp>, _>(column.physical.as_str())
                .map(|value| value.map(|instant| FieldValue::Temporal(EffectiveTime::Instant(instant.to_jiff())))),
            _ => row.try_get::<Option<String>, _>(column.physical.as_str())
                .map(|value| value.map(FieldValue::Text)),
        }.map_err(crate::error::internal)?;
        values.insert(column.physical.clone(), value);
    }
    Ok(Record {
        dependency: SourceDependency {
            source: RecordIdentity {
                table_id: table,
                row_id: id,
            },
            revision: row
                .try_get("row_revision")
                .map_err(crate::error::internal)?,
        },
        fields: PhysicalRow::from_storage(values),
    })
}

fn identity(record: &Record, column: &Column) -> Result<RecordIdentity, Status> {
    let row_id = record
        .value(column)?
        .parse::<i64>()
        .map_err(|_| Status::invalid_argument("Inventory link must identify one record"))?;
    if row_id <= 0 {
        return Err(Status::invalid_argument(
            "Inventory link must identify one record",
        ));
    }
    Ok(RecordIdentity {
        table_id: column
            .target_table_id
            .ok_or_else(|| Status::data_loss("Inventory link has no target"))?,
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
            .ok_or_else(|| Status::failed_precondition("Inventory document header is required"))?
            .value(column)
    }
}

fn temporal(line: &Record, header: Option<&Record>, column: &Column) -> Result<EffectiveTime, Status> {
    let record = if column.table_id == line.dependency.source.table_id {
        line
    } else {
        header.ok_or_else(|| Status::failed_precondition("Inventory document header is required"))?
    };
    match record.field(column)? {
        FieldValue::Temporal(value) => Ok(*value),
        _ => Err(Status::data_loss("Expected a temporal inventory field")),
    }
}

fn date(line: &Record, header: Option<&Record>, column: &Column) -> Result<jiff::civil::Date, Status> {
    match temporal(line, header, column)? {
        EffectiveTime::Date(date) => Ok(date),
        _ => Err(Status::data_loss("Expected an inventory date without a time")),
    }
}

fn flag(record: &Record, column: &Column) -> Result<bool, Status> {
    match record
        .fields
        .get(&column.physical)
        .and_then(|value| value.as_ref()).and_then(FieldValue::text)
    {
        Some("true") => Ok(true),
        None | Some("false") => Ok(false),
        _ => Err(Status::data_loss("Inventory posting flag is not a boolean")),
    }
}

fn unchanged(
    binding: &Binding,
    table: i64,
    saved: &BTreeMap<String, Option<String>>,
    current: &Record,
) -> bool {
    columns(binding, table).iter().all(|column| unchanged_column(column, saved, current))
}

fn unchanged_column(column: &Column, saved: &BTreeMap<String, Option<String>>, current: &Record) -> bool {
    let before = saved.get(&column.physical).and_then(|value| value.as_deref());
    let after = current.fields.get(&column.physical).and_then(|value| value.as_ref()).map(FieldValue::snapshot);
    let after = after.as_deref();
    if before == after { return true; }
    match (column.kind, before, after) {
        (ColumnKind::Decimal | ColumnKind::Money, Some(before), Some(after)) => {
            matches!((parse_decimal_exact(before), parse_decimal_exact(after)), (Ok(a), Ok(b)) if a == b)
        }
        _ => false,
    }
}

fn receipt_cost_unchanged(binding: &Binding, saved: &SourceEvidence, line: &Record, header: Option<&Record>) -> bool {
    std::iter::once(&binding.quantity).chain(binding.amount.iter())
        .chain(binding.provisional.iter()).chain(binding.estimate_reason.iter()).chain(binding.estimate_date.iter())
        .all(|column| {
            if column.table_id == line.dependency.source.table_id {
                unchanged_column(column, &saved.fields, line)
            } else {
                header.is_some_and(|header| unchanged_column(column, &saved.header_fields, header))
            }
        })
}

async fn retained(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    id: i64,
) -> Result<Vec<SourceEvidence>, Status> {
    let snapshots: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT COALESCE((SELECT revision.evidence->'source' FROM inventory_movement_revisions revision
            WHERE revision.event_id = inventory_events.id ORDER BY revision.id DESC LIMIT 1), source_snapshot->'source')
        FROM inventory_events WHERE schema_id = $1 AND (
            (source_table_id = $2 AND source_row_id = $3)
            OR (source_snapshot #>> '{source,header,source,table_id}' = $2::TEXT AND source_snapshot #>> '{source,header,source,row_id}' = $3::TEXT)) ORDER BY id",
    ).bind(schema).bind(table).bind(id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    snapshots
        .into_iter()
        .map(|value| serde_json::from_value(value).map_err(crate::error::internal))
        .collect()
}

pub(super) async fn lock_source(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
) -> Result<(), Status> {
    let bound: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND (source_table_id = $2 OR header_table_id = $2))")
        .bind(schema).bind(table).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if bound {
        configuration::lock(tx, schema).await?;
    }
    Ok(())
}

async fn reject_script_stock(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    row: Option<i64>,
) -> Result<(), Status> {
    let conflict: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM quantity_ledger_script_contributions WHERE source_table_definition_id = $1 AND ($2::BIGINT IS NULL OR source_row_id = $2) AND signed_amount <> 0)")
        .bind(table).bind(row).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if conflict {
        return Err(Status::failed_precondition(
            "This document already changes stock through quantity scripts; reconcile and remove those independent effects before enabling inventory posting",
        ));
    }
    Ok(())
}

pub(super) async fn preflight(
    tx: &mut Transaction<'_, Postgres>,
    binding: &Binding,
) -> Result<(), Status> {
    if binding.trigger != PostingTrigger::BooleanTransition
        || !matches!(
            binding.effect,
            BindingEffect::Receipt
                | BindingEffect::Delivery
                | BindingEffect::Scrap
                | BindingEffect::CustomerReturn
                | BindingEffect::SupplierReturn
                | BindingEffect::Transfer
                | BindingEffect::Dispatch
                | BindingEffect::Arrival
                | BindingEffect::StockCount
        )
    {
        return Err(Status::failed_precondition(
            "This document role requires its explicit inventory adapter; automatic posting currently requires a mapped boolean posting flag and a stock movement role",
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
            return Err(Status::invalid_argument(
                "Inventory document bindings require user-defined tables",
            ));
        }
        reject_script_stock(tx, table, None).await?;
    }
    let source = table_source::load(&mut **tx, binding.source_table_id).await?;
    let posting = binding
        .posting
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("Map the document posting flag"))?;
    let (join, predicate) = if let Some(header) = binding.header_table_id {
        let header = table_source::load(&mut **tx, header).await?;
        let link = binding
            .header_link
            .as_ref()
            .ok_or_else(|| Status::data_loss("Document header link is absent"))?;
        (
            format!(
                "JOIN {} header ON header.id = source.{} AND header.deleted = FALSE",
                header.read_sql(),
                quote(&link.physical)
            ),
            format!("header.{} = TRUE", quote(&posting.physical)),
        )
    } else {
        (
            String::new(),
            format!("source.{} = TRUE", quote(&posting.physical)),
        )
    };
    let unexplained: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} source {} WHERE source.deleted = FALSE AND {} AND NOT EXISTS (SELECT 1 FROM inventory_events event WHERE event.schema_id = $1 AND event.source_table_id = $2 AND event.source_row_id = source.id))",
        source.read_sql(), join, predicate
    ))).bind(binding.schema_id).bind(binding.source_table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if unexplained {
        return Err(Status::failed_precondition(
            "Already-posted source records have no inventory history; reconcile their opening adoption before enabling this workflow",
        ));
    }
    Ok(())
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let table = context.table.table_definition_id;
    let schema = context.table.schema_id;
    lock_source(tx, schema, table).await?;
    let Some(id) = context.record_id else {
        return Ok(());
    };
    let history = retained(tx, schema, table, id).await?;
    if context.mutation == RowMutation::Delete {
        if !history.is_empty() {
            return Err(Status::failed_precondition(
                "This record has posted inventory and cannot be deleted while its inventory history is retained",
            ));
        }
        return Ok(());
    }
    if phase == RowPhase::BeforeWrite {
        return Ok(());
    }
    for evidence in &history {
        let binding = Binding::load(&mut **tx, schema, evidence.binding.binding_id).await?;
        let current = load_record(tx, &binding, table, id).await?;
        let saved = if evidence.line.source.table_id == table {
            &evidence.fields
        } else {
            &evidence.header_fields
        };
        if !unchanged(&binding, table, saved, &current) {
            return Err(Status::failed_precondition(
                "This edit changes posted inventory facts and requires a coordinated document and inventory correction. Unrelated fields remain editable",
            ));
        }
    }
    let bindings: Vec<i64> = sqlx::query_scalar("SELECT binding.id FROM inventory_bindings binding WHERE binding.schema_id = $1 AND binding.deleted = FALSE AND (binding.enabled = TRUE OR EXISTS (SELECT 1 FROM inventory_events event WHERE event.binding_id = binding.id)) AND (binding.source_table_id = $2 OR binding.header_table_id = $2) ORDER BY binding.id")
        .bind(schema).bind(table).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for binding_id in bindings {
        let binding = Binding::load(&mut **tx, schema, binding_id).await?;
        if binding.trigger != PostingTrigger::BooleanTransition {
            continue;
        }
        let current = load_record(tx, &binding, table, id).await?;
        if !history.is_empty() {
            reject_script_stock(tx, table, Some(id)).await?;
        }
        if table == binding.source_table_id && binding.header_table_id.is_some() {
            let link = binding
                .header_link
                .as_ref()
                .ok_or_else(|| Status::data_loss("Document header mapping is missing"))?;
            let header_id = identity(&current, link)?;
            let header = load_record(tx, &binding, header_id.table_id, header_id.row_id).await?;
            if flag(
                &header,
                binding
                    .posting
                    .as_ref()
                    .ok_or_else(|| Status::data_loss("Posting mapping is missing"))?,
            )? && history.is_empty()
            {
                return Err(Status::failed_precondition(
                    "Cannot add or move a line into an already-posted stock document",
                ));
            }
            continue;
        }
        if !binding.enabled {
            continue;
        }
        if !flag(
            &current,
            binding
                .posting
                .as_ref()
                .ok_or_else(|| Status::data_loss("Posting mapping is missing"))?,
        )? {
            continue;
        }
        if history
            .iter()
            .any(|source| source.binding.binding_id == binding.id)
        {
            continue;
        }
        let actor = context.actor_id.ok_or_else(|| {
            Status::unauthenticated("Stock document posting requires an authenticated actor")
        })?;
        let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(actor)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let actor = OperationContext {
            actor_id: actor,
            role: &role,
            profile_name: context.table.profile_name,
        };
        post(tx, &actor, &binding, current).await?;
    }
    Ok(())
}

async fn validate_accounting_owner(tx: &mut Transaction<'_, Postgres>, binding: &Binding) -> Result<(), Status> {
    if configuration::Settings::load(&mut **tx, binding.schema_id)
        .await?
        .accounting_enabled
    {
        let independently_posted: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_accounting_definitions WHERE schema_id = $1 AND (table_definition_id = $2 OR table_definition_id = $3))",
        ).bind(binding.schema_id).bind(binding.source_table_id).bind(binding.header_table_id)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if independently_posted {
            return Err(Status::failed_precondition(
                "This document already has ordinary accounting posting; its inventory/accounting effect ownership must be reconciled before enabling a second posting path",
            ));
        }
    }
    Ok(())
}

async fn post(
    tx: &mut Transaction<'_, Postgres>,
    actor: &OperationContext<'_>,
    binding: &Binding,
    document: Record,
) -> Result<(), Status> {
    let fingerprint = binding.fingerprint()?;
    if binding.preflight_fingerprint.as_deref() != Some(fingerprint.as_str()) {
        return Err(Status::failed_precondition(
            "Inventory workflow changed; repeat adoption preflight",
        ));
    }
    for table in std::iter::once(binding.source_table_id).chain(binding.header_table_id) {
        rbac::authorize_catalogue_read_on(&mut **tx, actor.role, table).await?;
    }
    validate_accounting_owner(tx, binding).await?;
    let accepted_revision_id: i64 = sqlx::query_scalar("SELECT id FROM inventory_binding_revisions WHERE schema_id = $1 AND binding_id = $2 AND fingerprint = $3 ORDER BY id DESC LIMIT 1")
        .bind(binding.schema_id).bind(binding.id).bind(&fingerprint).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::failed_precondition("Inventory binding has no accepted configuration revision"))?;
    let (lines, header) = if binding.header_table_id.is_some() {
        let source = table_source::load(&mut **tx, binding.source_table_id).await?;
        let link = binding
            .header_link
            .as_ref()
            .ok_or_else(|| Status::data_loss("Document header link is missing"))?;
        let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE {} = $1 AND {} AND deleted = FALSE ORDER BY id FOR SHARE NOWAIT",
            source.physical_relation(), quote(&link.physical), source.scope_predicate()
        ))).bind(document.dependency.source.row_id).fetch_all(&mut **tx).await.map_err(operations::lock_error)?;
        let mut lines = Vec::new();
        for id in ids {
            lines.push(load_record(tx, binding, binding.source_table_id, id).await?);
        }
        (lines, Some(document))
    } else {
        (vec![document], None)
    };
    if lines.is_empty() {
        return Err(Status::failed_precondition(
            "Add stock lines before posting this document",
        ));
    }
    if let Some(header) = &header {
        reject_script_stock(
            tx,
            header.dependency.source.table_id,
            Some(header.dependency.source.row_id),
        )
        .await?;
    }
    let mut pools: BTreeMap<i64, PoolChange> = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut counted_locations = BTreeSet::new();
    for line in lines {
        reject_script_stock(
            tx,
            binding.source_table_id,
            Some(line.dependency.source.row_id),
        )
        .await?;
        let duplicate: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_events WHERE schema_id = $1 AND source_table_id = $2 AND source_row_id = $3)")
            .bind(binding.schema_id).bind(binding.source_table_id).bind(line.dependency.source.row_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if duplicate {
            return Err(Status::already_exists(
                "A document line already has an accepted inventory movement",
            ));
        }
        let (pool_id, draft, evidence) = derive_line(tx, actor, binding, &line, header.as_ref(), accepted_revision_id, &fingerprint, &mut counted_locations).await?;
        sources.insert(draft.external_identity.clone().unwrap(), evidence);
        pools.entry(pool_id).or_insert_with(|| PoolChange { pool_id, events: vec![], costs: vec![], corrections: vec![] }).events.push(draft);
    }
    let preview = operations::prepare_on(
        tx,
        actor,
        Uuid::new_v4(),
        ManualRequest {
            kind: OperationKind::PostMovements,
            reason: "Post configured stock document".into(),
            pools: pools.into_values().collect(),
            accounting: None,
        },
        &sources,
    )
    .await?;
    operations::apply_on(tx, actor, preview.operation_id, &preview.fingerprint).await?;
    Ok(())
}

async fn derive_line(
    tx: &mut Transaction<'_, Postgres>, actor: &OperationContext<'_>, binding: &Binding,
    line: &Record, header: Option<&Record>, accepted_revision_id: i64, fingerprint: &str,
    counted_locations: &mut BTreeSet<(i64, Location)>,
) -> Result<(i64, EventDraft, SourceEvidence), Status> {
    if let Some(owned) = &binding.owned {
        if value(&line, header, owned)? != "true" {
            return Err(Status::failed_precondition(
                "This line is not confirmed as profile-owned stock",
            ));
        }
    }
    let item = identity(&line, &binding.item)?;
    let (pool_id, currency, active): (i64, String, Option<i64>) = sqlx::query_as("SELECT id, currency, active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND item_table_id = $2 AND item_row_id = $3 AND base_unit = $4")
        .bind(binding.schema_id).bind(item.table_id).bind(item.row_id).bind(&binding.units.base).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::failed_precondition(format!("Set up opening stock and the stock quantity target for item {} before posting", item.row_id)))?;
    let quantity = binding.units.convert(
        parse_decimal_exact(line.value(&binding.quantity)?)
            .map_err(Status::invalid_argument)?,
    )?;
    let effective = temporal(&line, header, &binding.date)?;
    let location = location(binding.location.as_ref(), &line, header)?;
    let sequence = u64::try_from(line.dependency.source.row_id).map_err(crate::error::internal)?;
    let original = if let Some(column) = &binding.original {
        let original = identity(&line, column)?;
        rbac::authorize_catalogue_read_on(&mut **tx, actor.role, original.table_id).await?;
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4 ORDER BY id")
            .bind(binding.schema_id).bind(pool_id).bind(original.table_id).bind(original.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        let active_events = match active {
            Some(active) => super::calculation::load(&mut **tx, binding.schema_id, pool_id, active).await?.snapshot.inputs().events().iter().map(|event| event.id.0).collect::<BTreeSet<_>>(),
            None => BTreeSet::new(),
        };
        let ids: Vec<_> = ids.into_iter().filter(|id| active_events.contains(id)).collect();
        let [id] = ids.as_slice() else {
            return Err(Status::failed_precondition(
                "Select an original line with exactly one accepted movement for this item",
            ));
        };
        Some(EventId(*id))
    } else {
        None
    };
    let movement = match binding.effect {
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
            if !counted_locations.insert((pool_id, location)) {
                return Err(Status::invalid_argument("A stock-count document must contain only one count for each item and location"));
            }
            let before = count_balance(tx, binding.schema_id, pool_id, active, effective, sequence, location, line.dependency.source).await?;
            let surplus = if quantity > before {
                let difference = super::allocation::subtract(quantity, before)?;
                Some(CostPortion { quantity: difference, total: accepted_cost(binding, &line, &currency, difference)?, finality: CostFinality::Final })
            } else {
                if let Some(amount) = &binding.amount {
                    if line.fields.get(&amount.physical).and_then(|value| value.as_ref()).and_then(FieldValue::text).is_some_and(|value| !value.is_empty()) {
                        return Err(Status::invalid_argument("This count has no surplus; leave its surplus cost empty"));
                    }
                }
                None
            };
            Movement::StockCount { location, counted: quantity, surplus }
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
            return Err(Status::failed_precondition(
                "This document role requires its explicit inventory adapter",
            ));
        }
    };
    let key = format!(
        "document:{}:{}",
        binding.source_table_id, line.dependency.source.row_id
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
    let draft = EventDraft { replaces: None,
        effective,
        sequence,
        movement,
        external_identity: Some(key),
        accounting_date: binding.accounting_date.as_ref().map(|column| {
            date(&line, header, column).map(super::accounting::BusinessDate)
        }).transpose()?,
    };
    Ok((pool_id, draft, evidence))
}

fn require_original(original: Option<EventId>) -> Result<EventId, Status> {
    original.ok_or_else(|| Status::failed_precondition("Select the original inventory movement"))
}

fn accepted_cost(binding: &Binding, line: &Record, currency: &str, base_quantity: rust_decimal::Decimal) -> Result<crate::column_types::money::IsoMoney, Status> {
    let column = binding.amount.as_ref().ok_or_else(|| Status::failed_precondition("Map the accepted stock cost"))?;
    if column.currency.as_deref() != Some(currency) {
        return Err(Status::failed_precondition("Accept an inventory currency conversion before posting this cost"));
    }
    let amount = money_from_decimal(parse_decimal_exact(line.value(column)?).map_err(Status::invalid_argument)?, currency)
        .map_err(Status::invalid_argument)?;
    match binding.amount_semantics {
        AmountSemantics::LineTotal => Ok(amount),
        AmountSemantics::UnitCost => MoneyCalculation::from(amount).mul(base_quantity)
            .and_then(|amount| amount.mul(binding.units.denominator))
            .and_then(|amount| amount.div(binding.units.numerator))
            .and_then(|amount| amount.finish(MoneyRounding::HalfUp)).map_err(Status::out_of_range),
    }
}

async fn count_balance(
    tx: &mut Transaction<'_, Postgres>, schema: i64, pool: i64, active: Option<i64>,
    effective: EffectiveTime, sequence: u64, location: Location, source_line: RecordIdentity,
) -> Result<rust_decimal::Decimal, Status> {
    let Some(active) = active else { return Ok(rust_decimal::Decimal::ZERO); };
    let calculation = super::calculation::load(&mut **tx, schema, pool, active).await?;
    calculation.snapshot.verify()?;
    let inputs = calculation.snapshot.inputs();
    let replaced: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4")
        .bind(schema).bind(pool).bind(source_line.table_id).bind(source_line.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let events: Vec<_> = inputs.events().iter()
        .filter(|event| !replaced.contains(&event.id.0) && (event.order.time, event.order.sequence) <= (effective, sequence)).cloned().collect();
    let ids: BTreeSet<_> = events.iter().map(|event| event.id).collect();
    let costs = inputs.cost_revisions().iter().filter(|cost| ids.contains(&cost.receipt)).cloned().collect();
    let before = super::snapshot::Inputs::new(inputs.pool().clone(), events, costs).evaluate()?;
    Ok(before.physical.get(&location).copied().unwrap_or_default())
}

fn finality(binding: &Binding, line: &Record, header: Option<&Record>) -> Result<CostFinality, Status> {
    let Some(column) = &binding.provisional else { return Ok(CostFinality::Final); };
    match value(line, header, column)? {
        "false" => Ok(CostFinality::Final),
        "true" => {
            let reason = binding.estimate_reason.as_ref().ok_or_else(|| Status::failed_precondition("Map the provisional cost reason"))?;
            let estimate_date = binding.estimate_date.as_ref().ok_or_else(|| Status::failed_precondition("Map the provisional cost estimate date"))?;
            let reason = value(line, header, reason)?;
            if reason.trim().is_empty() || reason.len() > 2048 || reason.chars().any(char::is_control) {
                return Err(Status::invalid_argument("Provisional purchase costs require a printable estimate reason of at most 2048 bytes"));
            }
            Ok(CostFinality::Provisional {
                reason: reason.to_owned(),
                estimated_on: date(line, header, estimate_date)?,
            })
        }
        _ => Err(Status::invalid_argument("Provisional cost flag must be an explicit boolean")),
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
                header.ok_or_else(|| Status::failed_precondition("Select the document header"))?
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
        return Err(Status::failed_precondition(
            "Map the destination stock location",
        ));
    }
    location(column, line, header)
}

pub(crate) async fn review_update(
    tx: &mut Transaction<'_, Postgres>, profile: &str, schema: i64, table: i64, id: i64,
    actor_id: Uuid, accepted: &str, accounting: Option<common::proto::komp_ac::inventory_valuation::AccountingOptions>,
    request_signature: &serde_json::Value,
) -> Result<Option<common::proto::komp_ac::inventory_valuation::OperationPreview>, Status> {
    use super::operation_model::{MovementChange, MovementCorrection};
    let enabled: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id = 'inventory_valuation')")
        .bind(profile).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !enabled {
        if !accepted.is_empty() { return Err(Status::failed_precondition("Inventory review is no longer available for this profile")); }
        return Ok(None);
    }
    lock_source(tx, schema, table).await?;
    let history = retained(tx, schema, table, id).await?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let actor = OperationContext { actor_id, role: &role, profile_name: profile };
    let mut pools: BTreeMap<i64, PoolChange> = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut counted = BTreeSet::new();
    for evidence in history {
        if !seen.insert((evidence.binding.binding_id, evidence.line.source)) { continue; }
        let binding = Binding::load(&mut **tx, schema, evidence.binding.binding_id).await?;
        let current = load_record(tx, &binding, table, id).await?;
        let saved = if evidence.line.source.table_id == table { &evidence.fields } else { &evidence.header_fields };
        if unchanged(&binding, table, saved, &current) { continue; }
        if binding.fingerprint()? != evidence.binding.fingerprint {
            return Err(Status::failed_precondition("The document binding changed; reconcile its configuration before editing posted stock"));
        }
        validate_accounting_owner(tx, &binding).await?;
        let line = load_record(tx, &binding, evidence.line.source.table_id, evidence.line.source.row_id).await?;
        let header = match &evidence.header {
            Some(header) => Some(load_record(tx, &binding, header.source.table_id, header.source.row_id).await?),
            None => None,
        };
        if let Some(link) = &binding.header_link {
            if Some(identity(&line, link)?) != header.as_ref().map(|header| header.dependency.source) {
                return Err(Status::failed_precondition("A posted line must remain on its original document"));
            }
        }
        let posting = binding.posting.as_ref().ok_or_else(|| Status::data_loss("Missing document posting flag"))?;
        if !flag(header.as_ref().unwrap_or(&line), posting)? {
            return Err(Status::failed_precondition("Keep the document posted when correcting its values; record a real return separately"));
        }
        reject_script_stock(tx, table, Some(id)).await?;
        reject_script_stock(tx, binding.source_table_id, Some(line.dependency.source.row_id)).await?;
        let (pool_id, mut replacement, source) = derive_line(tx, &actor, &binding, &line, header.as_ref(),
            evidence.binding.accepted_revision_id, &evidence.binding.fingerprint, &mut counted).await?;
        let active: Option<i64> = sqlx::query_scalar("SELECT active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(pool_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let active = active.ok_or_else(|| Status::failed_precondition("The item's opening stock has not been accepted"))?;
        let calculation = super::calculation::load(&mut **tx, schema, pool_id, active).await?;
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4")
            .bind(schema).bind(pool_id).bind(line.dependency.source.table_id).bind(line.dependency.source.row_id)
            .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        let events: Vec<_> = calculation.snapshot.inputs().events().iter().filter(|event| ids.contains(&event.id.0)).collect();
        let [event] = events.as_slice() else {
            return Err(Status::failed_precondition("This edit must retain the posted item's identity and its active movement"));
        };
        replacement.external_identity = None;
        sources.insert(format!("correction:{}", event.id.0), source);
        let change = match &replacement.movement {
            Movement::Receipt { location, .. } if receipt_cost_unchanged(&binding, &evidence, &line, header.as_ref()) => {
                MovementChange::AmendReceiptDetails {
                    effective: replacement.effective, location: *location, accounting_date: replacement.accounting_date,
                }
            }
            _ => MovementChange::Replace { replacement },
        };
        pools.entry(pool_id).or_insert_with(|| PoolChange { pool_id, events: vec![], costs: vec![], corrections: vec![] })
            .corrections.push(MovementCorrection { event: event.id, expected_calculation: active, change });
    }
    if pools.is_empty() {
        if !accepted.is_empty() { return Err(Status::failed_precondition("The document preview is no longer applicable; review the edit again")); }
        return Ok(None);
    }
    let accounting = super::api_contract::request(common::proto::komp_ac::inventory_valuation::PreviewRequest {
        kind: common::proto::komp_ac::inventory_valuation::OperationKind::CorrectMovements as i32,
        accounting, ..Default::default()
    })?.accounting;
    let request = ManualRequest { kind: OperationKind::CorrectMovements, reason: format!("Edit posted document {table}/{id}"), pools: pools.into_values().collect(), accounting };
    let preview = operations::prepare_on(tx, &actor, Uuid::new_v4(), request, &sources).await?;
    // Allocated calculation and obligation IDs are not part of what the user reviews.
    let review = serde_json::json!({
        "reason": preview.prepared.reason, "accounting": preview.prepared.accounting,
        "pools": preview.prepared.pools.iter().map(|pool| serde_json::json!({
            "pool": pool.pool_id, "dependencies": pool.dependency_fingerprint,
            "events": pool.events, "costs": pool.costs, "corrections": pool.corrections,
            "accounting": pool.accounting.iter().map(|obligation| serde_json::json!({
                "previous": obligation.previous, "change": obligation.change, "rule": obligation.rule,
                "business_date": obligation.business_date, "recognition": obligation.recognition, "state": obligation.state,
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    let fingerprint = super::snapshot::fingerprint(&serde_json::json!({"actor": actor_id, "profile": profile, "request": request_signature, "review": review}))?;
    let displayed = if accepted != fingerprint {
        if !accepted.is_empty() { return Err(Status::failed_precondition("Inventory or accounting changed since the preview; save again to review the current consequences")); }
        let mut displayed = super::api::preview_on(tx, &actor, preview.clone()).await?;
        displayed.operation_id.clear();
        displayed.fingerprint = fingerprint;
        Some(displayed)
    } else { None };
    // The caller also runs every ordinary document hook, then rolls back an unaccepted review.
    operations::apply_on(tx, &actor, preview.operation_id, &preview.fingerprint).await?;
    Ok(displayed)
}
