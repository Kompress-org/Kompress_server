//! Route both kinds of document through one account and seed credit notes from an issue.

use std::collections::{HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::{
    common::CellKind,
    document_data::{DocumentRevisionRequest, SourceRecord},
    einvoicing::CreateCreditNoteResponse,
    table_definition::LinkMode,
};
use common::typst_contract::path_segments;
use serde_json::Value;
use sqlx::PgConnection;
use tokio::sync::mpsc;
use tonic::{Code, Status};

use super::{
    correction,
    received::{CAC, CBC},
    service,
    storage::{self, Channel},
};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    cell::{Cell, cell_kind},
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    link_paths::{LinkDisplayCache, row_links},
    row_data::PhysicalRow,
};
use crate::db::DatabaseContext;
use crate::documents::{self, DocumentDataSnapshotRow, autogenerate::{BindingPath, binding_paths}};
use crate::error::internal;
use crate::i18n;
use crate::modules::xml::{
    self,
    path::Path,
    service::{Mapping, Source, mapping_on},
};
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::tables_data::operations::{
    computed_value::ComputedValues,
    post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction},
    copied_fields, link_positions::LinkPosition, row_history, row_restore, value_overrides,
};

#[derive(PartialEq, Eq)]
enum Kind {
    Invoice,
    CreditNote,
}

// Use expanded names. The prefixes in two user mappings need not agree.
fn matches_path(mapping: &Mapping, path: &Path, names: &[(&str, &str)]) -> bool {
    path.attribute.is_none()
        && path.elements.len() == names.len()
        && path
            .elements
            .iter()
            .zip(names)
            .all(|(step, &(uri, local))| {
                step.index == 1
                    && step.name.local == local
                    && mapping
                        .namespaces
                        .iter()
                        .any(|(prefix, ns)| prefix == &step.name.prefix && ns == uri)
            })
}

fn value_at<'a>(mut data: &'a Value, path: &[String]) -> Option<&'a Value> {
    for key in path {
        data = data.get(key)?;
    }
    Some(data)
}

impl Channel {
    pub(super) async fn for_document(
        mut self,
        connection: &mut PgConnection,
        document: &DocumentDataSnapshotRow,
    ) -> Result<Self, Status> {
        let Some(credit) = self.credit.take() else {
            return Ok(self);
        };
        let root = document
            .source_records
            .first()
            .ok_or_else(|| internal("missing invoice source"))?;
        let kind = if let Some(saved) = &document.invoice_xml {
            if saved.mapping_name == credit.mapping {
                Kind::CreditNote
            } else {
                Kind::Invoice
            }
        } else if root.table_def_id != credit.table_id {
            Kind::Invoice
        } else if self.table_id != credit.table_id {
            Kind::CreditNote
        } else {
            let (mapping, _) = mapping_on(connection, document.schema_id, &credit.mapping).await?;
            let column = mapping
                .nodes
                .iter()
                .find_map(|node| match &node.source {
                    Source::Column { column, .. }
                        if node.direction.exports()
                            && matches_path(
                                &mapping,
                                &node.path,
                                &[(CBC, "CreditNoteTypeCode")],
                            ) =>
                    {
                        Some(column.id)
                    }
                    _ => None,
                })
                .ok_or_else(|| i18n::status(Code::FailedPrecondition, "server-credit-type"))?;
            let path: String = sqlx::query_scalar(
                "SELECT field_path FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2
                   AND column_definition_id = $3 AND source_column_definition_id IS NULL ORDER BY ordinal LIMIT 1",
            ).bind(document.schema_id).bind(document.template_version_id).bind(column)
                .fetch_optional(connection).await.map_err(internal)?
                .ok_or_else(|| i18n::status(Code::FailedPrecondition, "server-credit-type"))?;
            match value_at(&document.data, &path_segments(&path).map_err(internal)?)
                .and_then(Value::as_str)
                .map(str::trim)
            {
                Some("381") => Kind::CreditNote,
                _ => Kind::Invoice,
            }
        };
        if kind == Kind::CreditNote {
            self.mapping = credit.mapping;
            self.format = credit.format;
            self.table_id = credit.table_id;
        }
        Ok(self)
    }
}

enum Selection<'a> {
    Editions(&'a [i64], &'a [i32]),
    Credits(&'a str),
}

#[derive(sqlx::FromRow)]
struct Sent {
    run: i64,
    revision: i32,
    xml: String,
    credit_note_mapping_id: Option<i64>,
}

// Match the exact edition once. Only confirmed originals can be credited.
// A credit reserves its amount while its own delivery is still open.
async fn sent(
    connection: &mut PgConnection,
    schema: i64,
    selection: Selection<'_>,
) -> Result<Vec<Sent>, Status> {
    let (runs, versions, original) = match selection {
        Selection::Editions(runs, versions) => (Some(runs), Some(versions), None),
        Selection::Credits(original) => (None, None, Some(original)),
    };
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT c.document_run_id AS run, c.last_revision AS revision, c.invoice_xml AS xml, channel.credit_note_mapping_id
         FROM doc_draft_cycles c
         JOIN einvoicing_channels channel ON channel.schema_id = c.schema_id AND channel.id = c.invoice_channel_id
         WHERE c.schema_id = $1 AND c.finalized_at IS NOT NULL AND c.discarded_at IS NULL
           AND ((c.document_run_id, c.last_revision) IN (SELECT * FROM unnest($2::BIGINT[], $3::INTEGER[]))
                OR c.corrects_xml_sha256 = $4)
           AND EXISTS (
               SELECT 1 FROM einvoicing_deliveries delivery
               WHERE delivery.schema_id = c.schema_id AND delivery.document_run_id = c.document_run_id
                 AND delivery.document_revision = c.last_revision AND delivery.document_sha256 = c.invoice_xml_sha256
                 AND delivery.channel_id = c.invoice_channel_id AND NOT delivery.retried
                 AND (delivery.confirmed_at IS NOT NULL OR ($4 IS NOT NULL AND (
                     delivery.status IN ('pending', 'unconfirmed')
                     OR (delivery.status = 'accepted' AND delivery.progress IS DISTINCT FROM 'undelivered')
                     OR (delivery.status = 'failed' AND delivery.retry_until > clock_timestamp() + INTERVAL '10 minutes')
                     OR ({contradicted}))))
           )",
        contradicted = storage::CONTRADICTED,
    ))).bind(schema).bind(runs).bind(versions).bind(original)
        .fetch_all(connection).await.map_err(internal)
}

/// The list and the write use the same eligibility decision. Only look up
/// editions the caller was authorized to read.
pub(super) async fn can_credit(
    connection: &mut PgConnection,
    schema: i64,
    runs: &[i64],
    versions: &[i32],
) -> Result<HashMap<(i64, i32), correction::Original>, Status> {
    let mut eligible = HashMap::new();
    if !runs.is_empty() {
        for edition in sent(connection, schema, Selection::Editions(runs, versions)).await? {
            if edition.credit_note_mapping_id.is_some()
                && let Ok(document) = xml::parse(&edition.xml)
                && let Ok(Some(original)) = correction::read_original(&document)
            {
                eligible.insert((edition.run, edition.revision), original);
            }
        }
    }
    Ok(eligible)
}

pub(super) async fn within_limit(
    connection: &mut PgConnection,
    schema: i64,
    original: &xml::XmlElement,
    digest: &str,
    reviewed: &xml::XmlElement,
    issued: Option<&str>,
) -> Result<bool, Status> {
    use super::review::payable;
    let mut remaining = payable(original)?;
    for Sent { xml: content, .. } in sent(connection, schema, Selection::Credits(digest)).await? {
        if issued.is_some_and(|own| crate::digest::sha256_hex(content.as_bytes()) == own) {
            continue;
        }
        let other = xml::parse(&content)?;
        if correction::is_credit_note(&other) {
            let Ok(rest) = remaining.sub(payable(&other)?) else {
                return Ok(false);
            };
            remaining = rest;
        }
    }
    let credit = payable(reviewed)?;
    Ok(!credit.amount().is_sign_negative()
        && remaining
            .sub(credit)
            .is_ok_and(|rest| !rest.amount().is_sign_negative()))
}

type Fields = HashMap<Vec<String>, BindingPath>;

struct Lines<'a> {
    table: i64,
    name: &'a str,
    owner: &'a str,
    via: Option<i64>,
}

fn lines(mapping: &Mapping, kind: Kind) -> Result<Lines<'_>, Status> {
    let local = match kind {
        Kind::Invoice => "InvoiceLine",
        Kind::CreditNote => "CreditNoteLine",
    };
    for node in &mapping.nodes {
        if node.direction.exports()
            && matches_path(mapping, &node.path, &[(CAC, local)])
            && let Source::Repeat { table, link, via } = &node.source
            && (kind == Kind::Invoice || via.is_none())
        {
            return Ok(Lines {
                table: table.id,
                name: &table.name,
                owner: &link.physical,
                via: via.as_ref().map(|value| value.column),
            });
        }
    }
    Err(i18n::status_args(
        Code::FailedPrecondition,
        "server-credit-lines",
        &[("table", mapping.table.name.clone())],
    ))
}

struct LinkPin {
    source_key: String,
    target_key: String,
    table: i64,
}

struct CopyPlan {
    columns: Vec<TableColumnMapping>,
    pairs: HashMap<i64, BindingPath>,
    pins: HashMap<i64, LinkPin>,
    manual: HashSet<String>,
}

struct SavedRow {
    fields: Vec<row_history::Field>,
    positions: HashMap<String, LinkPosition>,
}

fn copy_error(from: &str, to: &str) -> Status {
    i18n::status_args(Code::FailedPrecondition, "server-credit-copy",
        &[("source", from.to_owned()), ("target", to.to_owned())])
}

fn copy_value(field: &row_history::Field, value: &Cell, column: &TableColumnMapping) -> Result<Cell, Status> {
    let mismatch = || copy_error(&field.name, &column.display_name);
    let from = &field.field_type;
    let to = &column.field_type;
    if to.is_money() && let Some(currency) = &column.currency
        && match value {
            Cell::Money(amount) => amount.currency().iso_alpha_code != currency,
            _ => field.currency.is_some_and(|c| c.iso_alpha_code != currency),
        }
    {
        return Err(mismatch());
    }
    if from == to || (from == &FieldType::Int && to == &FieldType::BigInt)
        || (to == &FieldType::Text && cell_kind(from) == Some(CellKind::Text))
        || (from.link_target().is_some() && to.link_target().is_some())
    {
        return row_restore::restored_value(column, value);
    }
    if from.is_integer() && to == &FieldType::Numeric {
        return match value {
            Cell::Integer(value) => Ok(Cell::Decimal((*value).into())),
            Cell::Empty => Ok(Cell::Empty),
            _ => Err(mismatch()),
        };
    }
    Err(mismatch())
}

fn linked_record<'a>(
    sources: &'a [SourceRecord], origin: usize, path: &[i64], table: i64, id: i64, version: Option<i64>,
) -> Option<&'a SourceRecord> {
    let candidates = sources.iter().filter(|s| s.table_def_id == table && s.record_id == id);
    let exact = candidates.clone().filter(|s| s.via.as_ref().is_some_and(|via| {
        via.origin_index as usize == origin && via.links.iter().map(|l| l.column_id).eq(path.iter().copied())
    }));
    if let Some(first) = exact.clone().next() {
        return exact.into_iter().all(|s| s.row_version == first.row_version).then_some(first);
    }
    if let Some(version) = version
        && let Some(source) = candidates.clone().find(|s| s.row_version == Some(version))
    {
        return Some(source);
    }
    let first = candidates.clone().next()?;
    candidates.into_iter().all(|s| s.row_version == first.row_version).then_some(first)
}

async fn saved_fields(
    connection: &mut PgConnection,
    source: &SourceRecord,
) -> Result<SavedRow, Status> {
    let table = source.table_def_id;
    let version = source
        .row_version
        .ok_or_else(|| i18n::status(Code::FailedPrecondition, "server-credit-issued"))?;
    let saved = row_history::snapshot(connection, table, source.record_id, version)
        .await?
        .ok_or_else(|| i18n::status(Code::NotFound, "server-004fac34ae2c"))?;
    let columns = load_table_column_mappings(&mut *connection, table, &[])
        .await
        .map_err(internal)?;
    let visibility = crate::capabilities::for_table_on(connection, table)
        .await?
        .column_visibility(&source.table_name, &columns)?;
    let positions = saved.get("$link_positions").cloned().map(serde_json::from_value)
        .transpose().map_err(crate::error::data_loss)?.unwrap_or_default();
    Ok(SavedRow { fields: row_history::saved_fields(&saved, &columns, &visibility)?, positions })
}

impl CopyPlan {
    async fn new(
        connection: &mut PgConnection,
        source: i64,
        target: i64,
        fields: &Fields,
        targets: &Fields,
        mapping: &Mapping,
    ) -> Result<Self, Status> {
        let columns = load_table_column_mappings(&mut *connection, target, &[])
            .await
            .map_err(internal)?;
        let mut skip = crate::capabilities::registry().outputs(connection, target).await?.columns;
        skip.extend(
            sqlx::query_scalar::<_, String>(
                "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1 AND enforcement = $2",
            )
            .bind(target)
            .bind(common::blueprint::ScriptEnforcement::Strict.as_db())
            .fetch_all(&mut *connection)
            .await
            .map_err(internal)?,
        );
        let projections = sqlx::query_as::<_, (i64, i64, i64, bool)>(
            "SELECT p.output_column_id, p.link_column_id, p.source_column_id, p.overridable
             FROM table_definition_link_projections p
             JOIN table_definition_columns c ON c.id = p.output_column_id
             WHERE c.table_definition_id IN ($1, $2)",
        ).bind(source).bind(target).fetch_all(&mut *connection).await.map_err(internal)?;
        let projection = |id| {
            projections.iter().find(|(output, ..)| *output == id)
                .map(|&(_, link, source, editable)| (link, source, editable))
        };
        // The invoice number and calculated totals must never become inputs,
        // even when a design binds the same column at several paths.
        let mut ignored = HashSet::new();
        for node in mapping.nodes.iter().filter(|n| n.direction.exports()) {
            if let Source::Column { column, .. } = &node.source
                && node.path.attribute.is_none()
                && (matches_path(mapping, &node.path, &[(CBC, "ID")])
                    || node.path.elements.iter().rev().skip(1).any(|step| {
                        matches!(step.name.local.as_str(), "LegalMonetaryTotal" | "TaxTotal")
                            && mapping.namespaces.iter().any(|(prefix, ns)| prefix == &step.name.prefix && ns == CAC)
                    }))
            {
                ignored.insert(column.id);
            }
            if let Source::Repeat { table, link, .. } = &node.source
                && table.id == target && matches_path(mapping, &node.path, &[(CAC, "CreditNoteLine")])
            {
                ignored.insert(link.id);
            }
        }
        let from_links = row_links(connection, source).await?;
        let to_links = row_links(connection, target).await?;
        let mut pairs = HashMap::new();
        let mut pins = HashMap::new();
        let manual = value_overrides::targets(&mut *connection, target).await?.into_keys().collect();
        let mut add = |input: BindingPath, id: i64, path: &str| -> Result<(), Status> {
            let column = columns.iter().find(|c| c.id == id)
                .ok_or_else(|| copy_error(path, path))?;
            if !ignored.contains(&id) && !skip.contains(&column.physical_name) {
                if (!column.accepts_record_input() && !column.field_type.is_currency())
                    || common::system_column::is_system_column(&column.physical_name)
                    || pairs.get(&id).is_some_and(|old| old != &input)
                {
                    return Err(copy_error(path, &column.display_name));
                }
                pairs.insert(id, input);
            }
            Ok(())
        };
        // Match only paths shared by the designs. For a linked output the
        // destination needs its root link, even when only a projection is bound.
        for (key, to) in targets.iter().filter(|(_, b)| b.table == target) {
            if let Some(from) = fields.get(key) {
                let path = key.join(".");
                let from_projection = projection(from.column);
                let to_projection = projection(to.column);
                let a = from_projection.map_or(from.column, |p| p.0);
                let b = to_projection.map_or(to.column, |p| p.0);
                let label = |id| columns.iter().find(|c| c.id == id)
                    .map_or(path.as_str(), |c| c.display_name.as_str());
                let incompatible = || copy_error(&path, label(to.column));
                if from.table != source { return Err(incompatible()) }
                let required = to_projection.is_some_and(|(_, _, editable)| !editable);
                if required && to_projection.map(|p| p.1) != from_projection.map(|p| p.1)
                    && to_projection.map(|p| p.1) != from.source.first().map(|step| step.target.column)
                {
                    return Err(incompatible());
                }
                if !ignored.contains(&b) && (required || to_links.contains_key(&to.column)
                    || (to_projection.is_some() && from_links.contains_key(&a)))
                {
                    let right = to_links.get(&b).ok_or_else(incompatible)?;
                    let left = from_links.get(&a).filter(|link| link.target == right.target)
                        .ok_or_else(incompatible)?;
                    if !to.source.is_empty() && (right.mode != LinkMode::Copied
                        || !from.source.iter().map(|s| s.target).eq(to.source.iter().map(|s| s.target)))
                    {
                        return Err(incompatible());
                    }
                    pins.insert(b, LinkPin {
                        source_key: left.version_column.clone(),
                        target_key: right.version_column.clone(),
                        table: right.target,
                    });
                    add(BindingPath { table: source, column: a, source: Vec::new() }, b, &path)?;
                }
                if !to_links.contains_key(&to.column) && !required {
                    add(from.clone(), to.column, &path)?;
                }
            }
        }
        let columns = columns.into_iter().filter(|c| !skip.contains(&c.physical_name)).collect();
        Ok(Self { columns, pairs, pins, manual })
    }

    async fn copy(
        &self,
        connection: &mut PgConnection,
        sources: &[SourceRecord],
        origin: usize,
        saved: &SavedRow,
        role: &str,
    ) -> Result<(HashMap<String, Cell>, copied_fields::Plan), Status> {
        let mut row = HashMap::new();
        let mut terms = copied_fields::Plan::default();
        let mut linked = HashMap::<_, SavedRow>::new();
        for column in &self.columns {
            if let Some(from) = self.pairs.get(&column.id) {
                let name = &column.display_name;
                let missing = || copy_error(name, name);
                let mut field = saved.fields.iter().find(|f| f.id == from.column).ok_or_else(missing)?;
                let mut route = Vec::new();
                let mut position: Option<&LinkPosition> = None;
                for step in &from.source {
                    route.push(field.id);
                    let pin = match position {
                        Some(parent) => parent.links.get(&step.version_column),
                        None => saved.positions.get(&step.version_column),
                    };
                    let id = match pin {
                        Some(pin) if pin.table == step.target.table => pin.id,
                        Some(_) => return Err(copy_error(&field.name, name)),
                        None => field.value.link_id().ok_or_else(|| copy_error(&field.name, name))?,
                    };
                    let source = linked_record(sources, origin, &route, step.target.table, id, pin.map(|p| p.version))
                        .ok_or_else(|| copy_error(&field.name, name))?;
                    let key = (step.target.table, id, source.row_version);
                    let link_name = field.name.clone();
                    let next = match linked.entry(key) {
                        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(saved_fields(connection, source).await.map_err(|error| {
                                if matches!(error.code(), Code::NotFound | Code::FailedPrecondition) {
                                    copy_error(&link_name, name)
                                } else {
                                    error
                                }
                            })?)
                        }
                    };
                    position = pin;
                    field = next.fields.iter().find(|f| f.id == step.target.column).ok_or_else(missing)?;
                }
                let value = if let Some(cell) = position.and_then(|pin| pin.cells.get(&field.physical)) {
                    if cell.id != field.id || cell.field_type != field.field_type {
                        return Err(copy_error(&field.name, name));
                    }
                    let value = Cell::from_stored(cell.value.clone(), &cell.field_type, cell.currency(), &field.name)?;
                    copy_value(field, &value, column)?
                } else {
                    copy_value(field, &field.value, column)?
                };
                if let Some(pin) = self.pins.get(&column.id)
                    && let Some(id) = value.link_id()
                {
                    let position = saved.positions.get(&pin.source_key).filter(|p| p.table == pin.table && p.id == id)
                        .ok_or_else(|| copy_error(&field.name, name))?;
                    rbac::authorize_catalogue_read_on(connection, role, pin.table).await?;
                    terms.restore_link(column.physical_name.clone(), pin.target_key.clone(), position.clone());
                }
                row.insert(column.physical_name.clone(), value);
            }
        }
        Ok((row, terms))
    }

    fn insert<'a>(
        &self, profile: &str, table: &str, actor: uuid::Uuid,
        data: HashMap<String, Cell>, terms: &'a copied_fields::Plan,
    ) -> TransactionalInsert<'a> {
        let modes = data.keys().filter(|name| self.manual.contains(*name))
            .map(|name| (name.clone(), value_overrides::OverrideWrite::Manual)).collect();
        TransactionalInsert {
            profile_name: profile.into(),
            table_name: table.into(),
            row: IncomingRow::Restore { data: PhysicalRow::from_storage(data), modes, terms },
            computed: ComputedValues::Server,
            actor,
            user_timezone: "UTC".into(),
            phone_country: None,
        }
    }

    fn reference(
        &self,
        mapping: &Mapping,
        original: &correction::Original,
        today: jiff::civil::Date,
        row: &mut HashMap<String, Cell>,
    ) -> Result<(), Status> {
        let billing = (CAC, "BillingReference");
        let invoice = (CAC, "InvoiceDocumentReference");
        for (path, text) in [
            (&[(CBC, "CreditNoteTypeCode")][..], "381".to_owned()),
            (&[(CBC, "IssueDate")][..], today.to_string()),
            (&[billing, invoice, (CBC, "ID")][..], original.number.clone()),
            (&[billing, invoice, (CBC, "IssueDate")][..], original.issue_date.to_string()),
        ] {
            for node in mapping.nodes.iter().filter(|n| n.direction.exports() && matches_path(mapping, &n.path, path)) {
                if let Source::Column { column, .. } = &node.source
                    && let Some(target) = self.columns.iter().find(|c| c.id == column.id)
                {
                    row.insert(
                        target.physical_name.clone(),
                        Cell::parse(&text, &target.field_type, None, &target.display_name)?,
                    );
                }
            }
        }
        Ok(())
    }
}

pub(super) async fn create(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: xml::Writer,
    role: &str,
    revision: &DocumentRevisionRequest,
) -> Result<CreateCreditNoteResponse, Status> {
    crate::tables_data::retry::retry_transaction("credit note", || {
        create_attempt(db, indexer, &writer, role, revision)
    }).await
}

async fn create_attempt(
    db: &DatabaseContext,
    indexer: &mpsc::Sender<IndexCommand>,
    writer: &xml::Writer,
    role: &str,
    revision: &DocumentRevisionRequest,
) -> Result<CreateCreditNoteResponse, Status> {
    let profile = &revision.profile_name;
    let mut tx = db.begin().await.map_err(internal)?;
    // The inserts can run aggregate scripts and must see the same owner and mapping.
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    let schema = service::require_enabled(&mut tx, profile).await?;
    let (snapshot, issue) = documents::read_invoice_revision_on(&mut tx, revision, Some(role))
        .await
        .map_err(documents::status)?;
    let invalid = || i18n::status(Code::FailedPrecondition, "server-credit-issued");
    let issue = issue.ok_or_else(invalid)?;
    let issued_mapping = issue.mapping()?;
    let key = (snapshot.document_run_id, snapshot.version_number);
    let original = can_credit(&mut tx, schema, &[key.0], &[key.1])
        .await?
        .remove(&key)
        .ok_or_else(invalid)?;
    let channel = storage::load_channel(&mut tx, schema, &issue.channel).await?;
    let credit = channel
        .credit
        .filter(|_| channel.id == issue.channel_id)
        .ok_or_else(|| i18n::status(Code::FailedPrecondition, "server-credit-pair"))?;
    let (mapping, _) = mapping_on(&mut tx, schema, &credit.mapping).await?;
    let Lines {
        table: line_table,
        name: line_name,
        owner,
        ..
    } = lines(&mapping, Kind::CreditNote)?;
    let items = lines(&issued_mapping, Kind::Invoice)?;
    for table in [mapping.table.id, line_table] {
        rbac::authorize_catalogue_on(&mut tx, role, table, action::INSERT).await?;
    }
    let versions: Vec<i64> = sqlx::query_scalar(
        "SELECT applied_template_version_id FROM active_templates WHERE schema_id = $1 AND root_table_definition_id = $2"
    ).bind(schema).bind(mapping.table.id).fetch_all(&mut *tx).await.map_err(internal)?;
    let version = match versions.as_slice() {
        [only] => *only,
        _ if versions.contains(&snapshot.template_version_id) => snapshot.template_version_id,
        _ => return Err(i18n::status(Code::FailedPrecondition, "server-credit-design")),
    };
    let fields = binding_paths(&mut tx, schema, snapshot.template_version_id, issued_mapping.table.id)
        .await.map_err(documents::status)?;
    let targets = binding_paths(&mut tx, schema, version, mapping.table.id)
        .await.map_err(documents::status)?;
    let header = CopyPlan::new(
        &mut tx,
        issued_mapping.table.id,
        mapping.table.id,
        &fields,
        &targets,
        &mapping,
    )
    .await?;
    let lines = CopyPlan::new(
        &mut tx,
        items.table,
        line_table,
        &fields,
        &targets,
        &mapping,
    )
    .await?;
    let root = snapshot.source_records.first().ok_or_else(invalid)?;
    let saved = saved_fields(&mut tx, root).await?;
    let owner_id = match items.via {
        Some(id) => saved.fields
            .iter()
            .find(|field| field.id == id)
            .and_then(|f| f.value.link_id())
            .ok_or_else(invalid)?,
        None => root.record_id,
    };
    let (mut row, terms) = header
        .copy(&mut tx, &snapshot.source_records, 0, &saved, role)
        .await?;
    let today = jiff::Timestamp::now().in_tz(&writer.timezone).map_err(internal)?.date();
    header.reference(&mapping, &original, today, &mut row)?;
    let mut cache = LinkDisplayCache::new();
    let record_id = insert_row_in_transaction(
        db,
        &mut tx,
        header.insert(profile, &mapping.table.name, writer.actor, row, &terms),
        indexer,
        &mut cache,
    )
    .await?
    .inserted_id;
    let mut ids = Vec::new();
    let mut rows = snapshot
        .source_records
        .iter()
        .enumerate()
        .filter(|(_, s)| s.table_def_id == items.table && s.via.is_none())
        .collect::<Vec<_>>();
    rows.sort_by_key(|(_, s)| s.record_id);
    for (origin, source) in rows {
        let saved = saved_fields(&mut tx, source).await?;
        let parent = saved.fields.iter().find(|field| field.physical == items.owner)
            .ok_or_else(|| copy_error(items.owner, owner))?;
        if parent.value.link_id() == Some(owner_id) {
            let (mut row, terms) = lines
                .copy(&mut tx, &snapshot.source_records, origin, &saved, role)
                .await?;
            row.insert(
                owner.to_owned(),
                Cell::Link {
                    id: record_id,
                    version: None,
                },
            );
            ids.push(
                insert_row_in_transaction(
                    db, &mut tx, lines.insert(profile, line_name, writer.actor, row, &terms), indexer, &mut cache,
                )
                .await?
                .inserted_id,
            );
        }
    }
    if ids.is_empty() {
        return Err(invalid());
    }
    tx.commit().await.map_err(crate::error::database)?;
    for (table, row_ids) in [(&*mapping.table.name, vec![record_id]), (line_name, ids)] {
        notify_indexer(
            indexer,
            IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
                profile_name: profile.clone(),
                table_name: table.into(),
                row_ids,
            }),
        );
    }
    Ok(CreateCreditNoteResponse {
        table_name: mapping.table.name,
        record_id,
    })
}

#[test]
fn credit_values_require_compatible_columns() {
    use serde_json::json;
    for (from, value, to, expected) in [
        (FieldType::Money, json!("3.50"), FieldType::Money, None),
        (FieldType::Int, json!(3), FieldType::Date, None),
        (FieldType::Int, json!(3), FieldType::Numeric, Some(Cell::Decimal(3.into()))),
        (FieldType::EmailAddress, json!("a@b.sk"), FieldType::Text, Some(Cell::Text("a@b.sk".into()))),
    ] {
        let saved = json!({
            "$history_fields": [{
                "id": 1, "name": "Billed", "physical": "col_1", "field_type": from,
                "currency": from.is_money().then_some("EUR")
            }],
            "col_1": value
        });
        let fields = row_history::saved_fields(&saved, &[], &Default::default()).unwrap();
        let column = TableColumnMapping {
            id: 2, ordinal: 1, physical_name: "col_2".into(), display_name: "Credited".into(),
            currency: to.is_money().then(|| "USD".into()), field_type: to,
            rounding: common::money::MoneyRounding::None, row_currency: Default::default(),
            generated_from_physical_column: None, generated_role: None,
        };
        let result = copy_value(&fields[0], &fields[0].value, &column);
        if let Some(value) = expected {
            assert_eq!(result.unwrap(), value);
        } else {
            let error = result.unwrap_err();
            assert!(error.message().contains("Billed") && error.message().contains("Credited"));
        }
    }
}

#[test]
fn credit_repeated_sources_match_origin_and_entire_path() {
    use common::proto::kompress::document_data::{SourceLink, SourcePath};
    let source = |origin_index, column_id, version| SourceRecord {
        table_def_id: 2, record_id: 7, row_version: Some(version),
        via: Some(SourcePath {
            origin_index,
            links: [4, column_id].map(|column_id| SourceLink { column_id, ..Default::default() }).into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let records = [source(0, 5, 1), source(1, 5, 2), source(1, 6, 2)];
    assert_eq!(linked_record(&records, 1, &[4, 5], 2, 7, None), Some(&records[1]));
    assert_eq!(linked_record(&records, 0, &[4, 5], 2, 7, None), Some(&records[0]));
    assert!(linked_record(&records, 3, &[4, 5], 2, 7, None).is_none());
    assert_eq!(linked_record(&records[1..], 3, &[4, 5], 2, 7, None).unwrap().row_version, Some(2));
}
