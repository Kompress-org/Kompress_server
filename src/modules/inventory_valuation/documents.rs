use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::komp_ac::table_definition::MoneyRounding;
use jiff_sqlx::ToSqlx;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac;
use crate::capabilities::contracts::{OperationContext, RowMutation};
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
    let mut select = vec!["row_revision".to_owned(), "deleted".to_owned()];
    for column in &fields {
        let name = quote(&column.physical);
        select.push(match column.kind {
            ColumnKind::Date | ColumnKind::Instant => name,
            _ => format!("{name}::TEXT AS {name}"),
        });
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {} FOR SHARE NOWAIT",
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
            deleted: row.try_get("deleted").map_err(crate::error::internal)?,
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

pub(super) async fn preflight(
    tx: &mut Transaction<'_, Postgres>,
    binding: &Binding,
) -> Result<(), Status> {
    if !matches!(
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
            "This document role requires its explicit inventory adapter; choose a supported stock movement role",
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
    }
    let source = table_source::load(&mut **tx, binding.source_table_id).await?;
    let (join, record) = if let Some(header) = binding.header_table_id {
        let header = table_source::load(&mut **tx, header).await?;
        let link = binding.header_link.as_ref().ok_or_else(|| Status::data_loss("Document header link is absent"))?;
        (format!("JOIN {} header ON header.id = source.{} AND header.deleted = FALSE", header.read_sql(), quote(&link.physical)), "header")
    } else { (String::new(), "source") };
    let predicate = match binding.trigger {
        PostingTrigger::BooleanTransition => format!("{record}.{} = TRUE", quote(&binding.posting.as_ref().ok_or_else(|| Status::invalid_argument("Map the document posting flag"))?.physical)),
        PostingTrigger::RowWrite => "TRUE".to_owned(),
        PostingTrigger::QuantityContribution => format!("EXISTS (SELECT 1 FROM quantity_ledger_script_contributions contribution WHERE contribution.source_table_definition_id = {} AND contribution.source_row_id = source.id AND contribution.signed_amount <> 0)", binding.source_table_id),
    };
    let settings = configuration::Settings::load(&mut **tx, binding.schema_id).await?;
    let date_owner = if binding.date.table_id == binding.source_table_id { "source" } else { "header" };
    let query = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} source {} WHERE source.deleted = FALSE AND {} AND {}.{} >= $3
         AND NOT EXISTS (SELECT 1 FROM inventory_events event WHERE event.schema_id = $1 AND event.source_table_id = $2 AND event.source_row_id = source.id))",
        source.read_sql(), join, predicate, date_owner, quote(&binding.date.physical)
    ))).bind(binding.schema_id).bind(binding.source_table_id);
    let unexplained = match settings.cutover {
        EffectiveTime::Date(date) => query.bind(date.to_sqlx()).fetch_one(&mut **tx).await,
        EffectiveTime::Instant(instant) => query.bind(instant.to_sqlx()).fetch_one(&mut **tx).await,
    }.map_err(crate::error::internal)?;
    if unexplained {
        return Err(Status::failed_precondition(
            "Already-posted source records have no inventory history; reconcile their opening adoption before enabling this workflow",
        ));
    }
    Ok(())
}

async fn derive_line(
    tx: &mut Transaction<'_, Postgres>, actor: &OperationContext<'_>, binding: &Binding,
    line: &Record, header: Option<&Record>, accepted_revision_id: i64, fingerprint: &str,
    counted_locations: &mut BTreeSet<(i64, Location, RecordIdentity)>,
    planned: &BTreeMap<i64, PoolChange>, sources: &BTreeMap<String, SourceEvidence>, unprocessed: &BTreeSet<EventId>,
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
        let change = planned.get(&pool_id);
        let mut ids: Vec<_> = ids.into_iter().filter(|id| active_events.contains(id) && !change.is_some_and(|change|
            change.corrections.iter().any(|correction| correction.event.0 == *id && matches!(correction.change, super::operation_model::MovementChange::Void)))).collect();
        if let Some(change) = change {
            for draft in &change.events {
                if draft.external_identity.as_ref().and_then(|key| sources.get(key)).is_some_and(|source| source.line.source == original) {
                    ids.push(draft.reserved_id.ok_or_else(|| Status::data_loss("A prepared document movement has no reserved identity"))?.0);
                }
            }
        }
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
            if !counted_locations.insert((pool_id, location, header.unwrap_or(line).dependency.source)) {
                return Err(Status::invalid_argument("A stock-count document must contain only one count for each item and location"));
            }
            let before = count_balance(tx, binding.schema_id, pool_id, active, effective, sequence, location, line.dependency.source, planned.get(&pool_id), unprocessed, actor.role).await?;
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
        "document:{}:{}:{}:{}",
        binding.id, binding.source_table_id, line.dependency.source.row_id, line.dependency.revision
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
    let draft = EventDraft { reserved_id: None, replaces: None,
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
    effective: EffectiveTime, sequence: u64, location: Location, source_line: RecordIdentity, planned: Option<&PoolChange>, unprocessed: &BTreeSet<EventId>, role: &str,
) -> Result<rust_decimal::Decimal, Status> {
    let inputs = match active {
        Some(active) => {
            let calculation = super::calculation::load(&mut **tx, schema, pool, active).await?;
            calculation.snapshot.verify()?;
            calculation.snapshot.inputs().clone()
        }
        None => super::snapshot::Inputs::new(operations::load_pool(tx, schema, pool, role).await?.0, vec![], vec![]),
    };
    let replaced: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_events WHERE schema_id = $1 AND pool_id = $2 AND source_table_id = $3 AND source_row_id = $4")
        .bind(schema).bind(pool).bind(source_line.table_id).bind(source_line.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut events = inputs.events().to_vec();
    let mut costs = inputs.cost_revisions().to_vec();
    if let Some(planned) = planned {
        super::movement_corrections::revise(active, &mut events, &mut costs, &planned.corrections)?;
        for draft in &planned.events {
            let id = draft.reserved_id.ok_or_else(|| Status::data_loss("A prepared document movement has no reserved identity"))?;
            events.push(Event { id, order: EffectiveOrder { time: draft.effective, sequence: draft.sequence, event: id }, movement: draft.movement.clone() });
        }
    }
    events.retain(|event| !replaced.contains(&event.id.0) && !unprocessed.contains(&event.id) && (event.order.time, event.order.sequence) <= (effective, sequence));
    let ids: BTreeSet<_> = events.iter().map(|event| event.id).collect();
    costs.retain(|cost| ids.contains(&cost.receipt));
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


fn evidence(binding: &Binding, revision: i64, fingerprint: &str, line: &Record, header: Option<&Record>) -> SourceEvidence {
    SourceEvidence {
        binding: BindingDependency { binding_id: binding.id, accepted_revision_id: revision, fingerprint: fingerprint.to_owned() },
        line: line.dependency.clone(), header: header.map(|record| record.dependency.clone()),
        fields: line.snapshot(), header_fields: header.map(Record::snapshot).unwrap_or_default(),
    }
}

async fn active_source(
    tx: &mut Transaction<'_, Postgres>, schema: i64, binding: i64, source: RecordIdentity,
) -> Result<Option<(i64, i64, Event, SourceEvidence)>, Status> {
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT event.id, event.pool_id FROM inventory_events event WHERE event.schema_id = $1 AND event.binding_id = $2 AND event.source_table_id = $3 AND event.source_row_id = $4 ORDER BY event.id DESC",
    ).bind(schema).bind(binding).bind(source.table_id).bind(source.row_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut found = None;
    for (id, pool) in rows {
        let active: Option<i64> = sqlx::query_scalar("SELECT active_calculation_id FROM inventory_pools WHERE schema_id = $1 AND id = $2")
            .bind(schema).bind(pool).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let Some(active) = active else { continue; };
        let calculation = super::calculation::load(&mut **tx, schema, pool, active).await?;
        let Some(event) = calculation.snapshot.inputs().events().iter().find(|event| event.id.0 == id) else { continue; };
        let saved: serde_json::Value = sqlx::query_scalar(
            "SELECT COALESCE((SELECT evidence->'source' FROM inventory_movement_revisions WHERE event_id = event.id ORDER BY id DESC LIMIT 1), source_snapshot->'source') FROM inventory_events event WHERE id = $1 AND schema_id = $2",
        ).bind(id).bind(schema).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if found.is_some() { return Err(Status::data_loss("A document contribution has more than one active inventory movement")); }
        let mut event = event.clone();
        if let Some(revision) = calculation.snapshot.inputs().cost_revisions().iter().rev().find(|revision| revision.receipt == event.id) {
            if let Movement::Receipt { portions, .. } = &mut event.movement { *portions = revision.portions.clone(); }
        }
        found = Some((pool, active, event, serde_json::from_value(saved).map_err(crate::error::internal)?));
    }
    Ok(found)
}

pub(crate) async fn review_change(
    tx: &mut Transaction<'_, Postgres>, profile: &str, schema: i64, table: i64, id: i64,
    mutation: RowMutation, actor_id: Option<Uuid>, review: common::proto::komp_ac::inventory_valuation::DocumentChangeReview,
    request_signature: &serde_json::Value, quantities: &mut crate::quantity_ledger::Reconciliation,
    accounting_before: Option<super::accounting::DocumentPosting>, projected_rows: &[crate::catalog::shared::row_data::ProjectedRow],
) -> Result<Option<common::proto::komp_ac::inventory_valuation::OperationPreview>, Status> {
    review_changes(tx, profile, schema, &[DocumentChange { table, id, mutation, accounting_before }], actor_id, review, request_signature, quantities, projected_rows).await
}

pub(crate) struct DocumentChange {
    pub table: i64,
    pub id: i64,
    pub mutation: RowMutation,
    pub accounting_before: Option<super::accounting::DocumentPosting>,
}

#[derive(Default)]
pub(crate) struct DocumentBatch {
    pub projected_rows: Vec<crate::catalog::shared::row_data::ProjectedRow>,
    pub changes: Vec<DocumentChange>,
    pub quantities: crate::quantity_ledger::Reconciliation,
}

pub(crate) async fn review_changes(
    tx: &mut Transaction<'_, Postgres>, profile: &str, schema: i64, changes: &[DocumentChange],
    actor_id: Option<Uuid>, review: common::proto::komp_ac::inventory_valuation::DocumentChangeReview,
    request_signature: &serde_json::Value, quantities: &mut crate::quantity_ledger::Reconciliation,
    projected_rows: &[crate::catalog::shared::row_data::ProjectedRow],
) -> Result<Option<common::proto::komp_ac::inventory_valuation::OperationPreview>, Status> {
    use super::operation_model::{MovementChange, MovementCorrection};
    let enabled: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE scope_name = $1 AND module_id = 'inventory_valuation')")
        .bind(profile).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if !enabled {
        if !review.fingerprint.is_empty() { return Err(Status::failed_precondition("Inventory review is no longer available")); }
        quantities.finish()?;
        return Ok(None);
    }
    let mut work = Vec::new();
    let mut accounting_changes = Vec::new();
    for change in changes {
        lock_source(tx, schema, change.table).await?;
        let bindings: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND (source_table_id = $2 OR header_table_id = $2) ORDER BY id",
        ).bind(schema).bind(change.table).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for binding in bindings { work.push((change.table, change.id, binding)); }
        accounting_changes.push(super::accounting::DocumentAccountingChange {
            before: change.accounting_before.clone(),
            after: super::accounting::capture_document_posting(tx, profile, schema, change.table, change.id).await?,
        });
    }
    for row in projected_rows.iter().chain(quantities.projected_rows()) {
        lock_source(tx, schema, row.table_definition_id).await?;
        let bindings: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM inventory_bindings WHERE schema_id = $1 AND deleted = FALSE AND (source_table_id = $2 OR header_table_id = $2) ORDER BY id",
        ).bind(schema).bind(row.table_definition_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for binding in bindings { work.push((row.table_definition_id, row.row_id, binding)); }
    }
    work.sort_unstable();
    work.dedup();
    if work.is_empty() {
        if !review.fingerprint.is_empty() { return Err(Status::failed_precondition("The document preview is no longer applicable")); }
        quantities.finish()?;
        return Ok(None);
    }
    let cutover = configuration::Settings::load(&mut **tx, schema).await?.cutover;
    let actor_id = actor_id.ok_or_else(|| Status::unauthenticated("Inventory document changes require an authenticated actor"))?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let actor = OperationContext { actor_id, role: &role, profile_name: profile };
    let mut pools: BTreeMap<i64, PoolChange> = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut counted = BTreeSet::new();
    let mut visited = BTreeSet::new();
    let mut pending = Vec::new();
    for (table, id, binding_id) in work {
        let binding = Binding::load(&mut **tx, schema, binding_id).await?;
        let fingerprint = binding.fingerprint()?;
        if binding.enabled && binding.preflight_fingerprint.as_deref() != Some(fingerprint.as_str()) {
            return Err(Status::failed_precondition("Inventory mapping changed; validate its configuration before saving"));
        }
        for source in std::iter::once(binding.source_table_id).chain(binding.header_table_id) {
            rbac::authorize_catalogue_read_on(&mut **tx, actor.role, source).await?;
        }
        let revision: i64 = sqlx::query_scalar("SELECT id FROM inventory_binding_revisions WHERE schema_id = $1 AND binding_id = $2 AND fingerprint = $3 ORDER BY id DESC LIMIT 1")
            .bind(schema).bind(binding.id).bind(&fingerprint).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        let ids = if table == binding.source_table_id {
            vec![id]
        } else {
            let source = table_source::load(&mut **tx, binding.source_table_id).await?;
            let link = binding.header_link.as_ref().ok_or_else(|| Status::data_loss("Document header link is missing"))?;
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE {} = $1 AND {} ORDER BY id FOR SHARE NOWAIT",
                source.physical_relation(), quote(&link.physical), source.scope_predicate(),
            ))).bind(id).fetch_all(&mut **tx).await.map_err(operations::lock_error)?
        };
        for line_id in ids {
            if !visited.insert((binding_id, line_id)) { continue; }
            let line = load_record(tx, &binding, binding.source_table_id, line_id).await?;
            let header = match &binding.header_link {
                Some(link) => {
                    let identity = identity(&line, link)?;
                    Some(load_record(tx, &binding, identity.table_id, identity.row_id).await?)
                }
                None => None,
            };
            let old = active_source(tx, schema, binding.id, line.dependency.source).await?;
            if !binding.enabled && old.is_none() { continue; }
            let contributes = match binding.trigger {
                PostingTrigger::RowWrite => true,
                PostingTrigger::BooleanTransition => flag(header.as_ref().unwrap_or(&line), binding.posting.as_ref().ok_or_else(|| Status::data_loss("Document posting mapping is missing"))?)?,
                PostingTrigger::QuantityContribution => sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM quantity_ledger_script_contributions contribution
                     JOIN quantity_ledger_owners owner ON owner.schema_id = $1 AND owner.name = 'column:' || contribution.target_table_definition_id || ':' || contribution.target_row_id || ':' || contribution.target_physical_column
                     WHERE contribution.signed_amount <> 0 AND ((contribution.source_table_definition_id = $2 AND contribution.source_row_id = $3) OR (contribution.source_table_definition_id = $4 AND contribution.source_row_id = $5)))",
                ).bind(schema).bind(binding.source_table_id).bind(line_id).bind(binding.header_table_id).bind(header.as_ref().map(|row| row.dependency.source.row_id))
                    .fetch_one(&mut **tx).await.map_err(crate::error::internal)?,
            };
            let active = !line.dependency.deleted && !header.as_ref().is_some_and(|row| row.dependency.deleted) && contributes;
            if let Some((_, _, _, saved)) = &old {
                if !accounting_changes.iter().any(super::accounting::DocumentAccountingChange::changed) && active && unchanged(&binding, binding.source_table_id, &saved.fields, &line)
                    && header.as_ref().map(|row| row.dependency.source) == saved.header.as_ref().map(|row| row.source)
                    && header.as_ref().is_none_or(|row| unchanged(&binding, row.dependency.source.table_id, &saved.header_fields, row)) {
                    continue;
                }
            }
            if !active && old.is_none() { continue; }
            let effective = if active { temporal(&line, header.as_ref(), &binding.date)? } else {
                old.as_ref().ok_or_else(|| Status::data_loss("Removed document movement is missing"))?.2.order.time
            };
            if old.is_none() && effective < cutover { continue; }
            pending.push((effective, line_id, binding.clone(), line, header, old, revision, fingerprint.clone(), active));
        }
    }
    pending.sort_by_key(|(effective, line, binding, ..)| (*effective, *line, binding.id));
    let mut unprocessed: BTreeSet<_> = pending.iter().filter_map(|(_, _, _, _, _, old, ..)| old.as_ref().map(|(_, _, event, _)| event.id)).collect();
    for (_, _, binding, line, header, old, revision, fingerprint, active) in pending {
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
                    sources.insert(draft.external_identity.clone().ok_or_else(|| Status::data_loss("Document event has no identity"))?, source);
                    pools.entry(pool).or_insert_with(|| PoolChange { pool_id: pool, events: vec![], costs: vec![], corrections: vec![] }).events.push(draft);
                }
            }
        }
    }
    if pools.is_empty() {
        quantities.finish()?;
        if !review.fingerprint.is_empty() { return Err(Status::failed_precondition("The document preview is no longer applicable; review the change again")); }
        return Ok(None);
    }
    let accounting = super::api_contract::request(common::proto::komp_ac::inventory_valuation::PreviewRequest {
        kind: common::proto::komp_ac::inventory_valuation::OperationKind::CorrectMovements as i32,
        accounting: review.accounting, ..Default::default()
    })?.accounting;
    let request = ManualRequest { kind: OperationKind::CorrectMovements, reason: "Reconcile document changes".into(), pools: pools.into_values().collect(), accounting };
    let preview = operations::prepare_document_on(tx, &actor, Uuid::new_v4(), request, &sources, accounting_changes).await?;
    let inserted: BTreeMap<_, _> = changes.iter().filter(|change| change.mutation == RowMutation::Insert).enumerate()
        .map(|(index, change)| (RecordIdentity { table_id: change.table, row_id: change.id }, -(index as i64) - 1)).collect();
    let fingerprint = review_fingerprint(tx, schema, actor_id, profile, request_signature, &preview, &inserted).await?;
    let displayed = if review.fingerprint != fingerprint {
        if !review.fingerprint.is_empty() { return Err(Status::failed_precondition("Inventory or accounting changed since the preview; review the current consequences")); }
        let mut displayed = super::api::preview_on(tx, &actor, preview.clone()).await?;
        displayed.operation_id.clear();
        displayed.fingerprint = fingerprint;
        Some(displayed)
    } else { None };
    operations::apply_with_quantities(tx, &actor, preview.operation_id, &preview.fingerprint, Some(quantities)).await?;
    quantities.finish()?;
    Ok(displayed)
}

async fn review_fingerprint(
    tx: &mut Transaction<'_, Postgres>, schema: i64, actor: Uuid, profile: &str,
    request: &serde_json::Value, preview: &super::operation_model::Preview, inserted: &BTreeMap<RecordIdentity, i64>,
) -> Result<String, Status> {
    let new_events: BTreeMap<_, _> = preview.prepared.pools.iter().flat_map(|pool| &pool.events)
        .enumerate().map(|(index, event)| (event.event.id, EventId(-(index as i64) - 1))).collect();
    let new_obligations: BTreeMap<_, _> = preview.prepared.pools.iter().flat_map(|pool| &pool.accounting)
        .enumerate().map(|(index, obligation)| (obligation.id, -(index as i64) - 1)).collect();
    let targets: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_quantity_targets WHERE schema_id = $1 AND adoption_operation_id = $2 ORDER BY pool_id, id")
        .bind(schema).bind(preview.operation_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let new_targets: BTreeMap<_, _> = targets.into_iter().enumerate().map(|(index, id)| (id, -(index as i64) - 1)).collect();
    let mut links = BTreeMap::new();
    for pool in &preview.prepared.pools {
        for source in pool.events.iter().filter_map(|event| event.source.as_ref())
            .chain(pool.corrections.iter().flatten().filter_map(|correction| correction.source.as_ref())) {
            for record in std::iter::once(&source.line).chain(source.header.iter()) {
                let fields: Vec<(String, i64)> = sqlx::query_as(
                    "SELECT column_meta.physical_name, link.linked_table_id FROM table_definition_columns column_meta JOIN table_definition_links link ON link.column_id = column_meta.id WHERE column_meta.table_definition_id = $1",
                ).bind(record.source.table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
                for (field, target) in fields { links.insert((record.source.table_id, field), target); }
            }
        }
    }
    let normalize_source = |source: &mut SourceEvidence| {
        for (table, fields) in std::iter::once((source.line.source.table_id, &mut source.fields))
            .chain(source.header.as_ref().map(|header| (header.source.table_id, &mut source.header_fields))) {
            for (field, value) in fields {
                if let (Some(target), Some(value)) = (links.get(&(table, field.clone())), value) {
                    if let Ok(row_id) = value.parse::<i64>() {
                        if let Some(id) = inserted.get(&RecordIdentity { table_id: *target, row_id }) { *value = id.to_string(); }
                    }
                }
            }
        }
        for record in std::iter::once(&mut source.line).chain(source.header.iter_mut()) {
            if let Some(id) = inserted.get(&record.source) { record.source.row_id = *id; }
        }
    };
    let normalize_movement = |movement: &mut Movement| {
        let original = match movement {
            Movement::CustomerReturn { issue, .. } => Some(issue),
            Movement::SupplierReturn { receipt, .. } => Some(receipt),
            Movement::Arrival { dispatch, .. } => Some(dispatch),
            _ => None,
        };
        if let Some(original) = original {
            if let Some(id) = new_events.get(original) { *original = *id; }
        }
    };
    let mut plans = Vec::new();
    for pool in &preview.prepared.pools {
        let calculation = super::calculation::load(&mut **tx, schema, pool.pool_id, pool.calculation_id).await?;
        let mut dependencies = calculation.dependencies.clone();
        for target in &mut dependencies.quantity_target_ids {
            if let Some(id) = new_targets.get(target) { *target = *id; }
        }
        for record in &mut dependencies.sources {
            if let Some(id) = inserted.get(&record.source) { record.source.row_id = *id; }
        }
        let mut ordered: Vec<_> = calculation.snapshot.inputs().events().iter().collect();
        ordered.sort_by_key(|event| event.order);
        let order: BTreeMap<_, _> = ordered.iter().enumerate().map(|(index, event)| (event.id, index as u64)).collect();
        let mut events = pool.events.clone();
        for event in &mut events {
            let position = order[&event.event.id];
            let normalized = new_events[&event.event.id];
            event.event.id = normalized;
            event.event.order.event = normalized;
            event.external_identity = None;
            normalize_movement(&mut event.event.movement);
            if let Some(source) = &mut event.source {
                if inserted.contains_key(&source.line.source) { event.event.order.sequence = position; }
                normalize_source(source);
            }
        }
        let mut corrections = pool.corrections.clone();
        for correction in corrections.iter_mut().flatten() {
            if let Some(source) = &mut correction.source { normalize_source(source); }
            if let Some(after) = &mut correction.after { normalize_movement(&mut after.movement); }
        }
        let mut obligations = pool.accounting.clone();
        for obligation in &mut obligations {
            obligation.id = new_obligations[&obligation.id];
            obligation.previous = obligation.previous.map(|id| new_obligations.get(&id).copied().unwrap_or(id));
            if let Some(id) = new_events.get(&obligation.change.event) { obligation.change.event = *id; }
            for source in &mut obligation.document_sources {
                if let Some(id) = inserted.get(source) { source.row_id = *id; }
            }
            for posting in &mut obligation.document_postings {
                posting.line_id = 0;
                if let Some(id) = inserted.get(&posting.source) { posting.source.row_id = *id; }
            }
        }
        plans.push(serde_json::json!({
            "pool": pool.pool_id, "previous": calculation.previous_id, "generation": calculation.expected_generation,
            "policy": calculation.policy_revision_id, "dependencies": dependencies,
            "events": events, "costs": pool.costs, "corrections": corrections, "accounting": obligations,
        }));
    }
    super::snapshot::fingerprint(&serde_json::json!({
        "actor": actor, "profile": profile, "request": request, "accounting": preview.prepared.accounting, "pools": plans,
    }))
}
