//! Route both kinds of document through one account and seed credit notes from an issue.

use std::collections::{BTreeSet, HashMap, HashSet};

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
    link_paths::{LinkDisplayCache, field_position_key, row_links},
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
    copied_fields, link_positions::{LinkPosition, Positions}, row_history, row_restore,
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
        let Some(credit) = &self.credit else {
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
            self.select_credit();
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
    owner_name: &'a str,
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
                owner_name: &link.name,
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

#[derive(Clone, Copy)]
struct Projection {
    link: i64,
    source: i64,
    editable: bool,
    mode: LinkMode,
}

#[derive(Default)]
struct Columns {
    by_id: HashMap<i64, TableColumnMapping>,
    computed: HashSet<i64>,
    excluded: HashSet<i64>,
    special: HashSet<i64>,
    projections: HashMap<i64, Projection>,
}

fn leaf(binding: &BindingPath) -> i64 {
    binding.source.last().map_or(binding.column, |step| step.target.column)
}

impl Columns {
    async fn load(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, fields: &Fields, targets: &Fields,
        invoice: &Mapping, credit: &Mapping,
    ) -> Result<Self, Status> {
        let mut result = Self::default();
        for mapping in [invoice, credit] {
            for node in mapping.nodes.iter().filter(|n| n.direction.exports()) {
                let path = &node.path;
                let special = ["ID", "InvoiceTypeCode", "CreditNoteTypeCode", "IssueDate", "DueDate"]
                    .iter().any(|name| matches_path(mapping, path, &[(CBC, name)]))
                    || matches_path(mapping, path, &[(CAC, "PaymentMeans"), (CBC, "PaymentDueDate")])
                    || path.attribute.is_none() && path.elements.first().is_some_and(|step| {
                        matches!(step.name.local.as_str(), "LegalMonetaryTotal" | "TaxTotal" | "BillingReference")
                            && mapping.namespaces.iter().any(|(prefix, ns)| prefix == &step.name.prefix && ns == CAC)
                    });
                match &node.source {
                    Source::Column { column, .. } if special => { result.special.insert(column.id); }
                    Source::Repeat { link, .. } => { result.special.insert(link.id); }
                    _ => {}
                }
            }
        }
        let tables = fields.values().chain(targets.values()).flat_map(|b| {
            std::iter::once(b.table).chain(b.source.last().map(|step| step.target.table))
        }).chain([credit.table.id]).collect::<HashSet<_>>();
        let projections = sqlx::query_as::<_, (i64, i64, i64, bool, i16)>(
            "SELECT p.output_column_id, p.link_column_id, p.source_column_id, p.overridable, p.mode
             FROM table_definition_link_projections p
             JOIN table_definition_columns c ON c.id = p.output_column_id
             WHERE c.table_definition_id = ANY($1)",
        ).bind(tables.iter().copied().collect::<Vec<_>>()).fetch_all(&mut **tx).await.map_err(internal)?;
        for (output, link, source, editable, mode) in projections {
            result.projections.insert(output, Projection {
                link, source, editable, mode: crate::table_definition::models::parse_link_mode(mode)?,
            });
        }
        for table in tables {
            let outputs = crate::capabilities::registry().outputs(tx, table).await?;
            let mut computed = crate::table_definition::lifecycle_policy::declared_ledger_projection_columns_in_tx(
                tx, table,
            ).await?;
            computed.extend(sqlx::query_scalar::<_, String>(
                "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1 AND enforcement = $2",
            ).bind(table).bind(common::blueprint::ScriptEnforcement::Strict.as_db())
                .fetch_all(&mut **tx).await.map_err(internal)?);
            let columns = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
            // The title, balance label and formatted original reference in a
            // shared design are derived solely from fields that must change.
            if [invoice.table.id, credit.table.id].contains(&table) && !computed.is_empty() {
                let model = crate::table_script::derived::DerivedModel::load(tx, table).await?;
                let ids = columns.iter().map(|c| (c.physical_name.as_str(), c.id)).collect::<HashMap<_, _>>();
                for output in model.ordered_outputs()? {
                    let inputs = model.own_row_inputs(&output);
                    if computed.contains(&output) && !inputs.is_empty()
                        && inputs.iter().all(|name| ids.get(name).is_some_and(|id| result.special.contains(id)))
                        && let Some(id) = ids.get(output.as_str())
                    {
                        result.special.insert(*id);
                    }
                }
            }
            for column in columns {
                if outputs.whole_table || outputs.columns.contains(&column.physical_name) {
                    result.excluded.insert(column.id);
                }
                if computed.contains(&column.physical_name) {
                    result.computed.insert(column.id);
                }
                result.by_id.insert(column.id, column);
            }
        }
        for binding in fields.values().chain(targets.values()) {
            if !result.by_id.contains_key(&leaf(binding)) || !result.by_id.contains_key(&binding.column) {
                return Err(i18n::status(Code::FailedPrecondition, "server-credit-design"));
            }
        }
        Ok(result)
    }

    fn writable(&self, id: i64) -> bool {
        self.by_id.get(&id).is_some_and(|c| {
            !self.computed.contains(&id) && !self.excluded.contains(&id)
                && !common::system_column::is_system_column(&c.physical_name)
                && (c.accepts_record_input() || c.field_type.is_currency())
                && !self.projections.get(&id).is_some_and(|p| !p.editable)
        })
    }

    fn name(&self, id: i64) -> &str {
        &self.by_id[&id].display_name
    }

    fn select(
        &self, fields: &mut Fields, targets: &mut Fields,
        invoice: &Mapping, credit: &Mapping, items: i64, lines: i64, issued: &Value,
    ) -> Vec<(String, Option<Vec<String>>)> {
        let mut missing = Vec::new();
        let mut shared = HashSet::new();
        for path in fields.keys().chain(targets.keys().filter(|key| !fields.contains_key(*key))) {
            let from = fields.get(path);
            let to = targets.get(path);
            if from.into_iter().chain(to).any(|b| self.excluded.contains(&leaf(b)) || self.special.contains(&leaf(b)))
                || to.is_some_and(|b| self.by_id[&leaf(b)].physical_name == "id")
            {
                continue;
            }
            if let (Some(a), Some(b)) = (from, to)
                && ((a.table == invoice.table.id && b.table == credit.table.id)
                    || (a.table == items && b.table == lines))
            {
                shared.insert(path.clone());
                continue;
            }
            if let Some(b) = from && !self.computed.contains(&leaf(b)) && has_value(issued, path) {
                missing.push((self.name(leaf(b)).to_owned(), None));
            }
            if let Some(b) = to && self.writable(leaf(b)) {
                missing.push((self.name(leaf(b)).to_owned(), Some(path.clone())));
            }
        }
        fields.retain(|key, _| shared.contains(key));
        targets.retain(|key, _| shared.contains(key));
        missing
    }
}

fn same_value(
    from: &TableColumnMapping, to: &TableColumnMapping, before: Option<&Value>, after: Option<&Value>,
) -> bool {
    let (Some(a), Some(b)) = (before.and_then(Value::as_str), after.and_then(Value::as_str)) else {
        return false;
    };
    if a.is_empty() || b.is_empty() {
        return a == b;
    }
    let left = &from.field_type;
    let right = &to.field_type;
    if left.is_integer() && right == &FieldType::Text {
        return a.parse::<i64>().is_ok_and(|n| n.to_string() == b);
    }
    if left.is_numeric() && right.is_numeric() {
        if left.is_money() != right.is_money()
            || matches!((&from.currency, &to.currency), (Some(x), Some(y)) if x != y)
        {
            return false;
        }
        if left.is_money() && let Some(currency) = from.currency.as_deref().or(to.currency.as_deref()) {
            let money = |value| common::iso_money::money_from_strings(currency, value);
            return matches!((money(a), money(b)), (Ok(x), Ok(y)) if x == y);
        }
        let decimal = common::decimal::parse_decimal_exact;
        return matches!((decimal(a), decimal(b)), (Ok(x), Ok(y)) if x == y);
    }
    if matches!((left, right), (FieldType::Instant(_), FieldType::Instant(_))) {
        return matches!((a.parse::<jiff::Timestamp>(), b.parse::<jiff::Timestamp>()), (Ok(x), Ok(y)) if x == y);
    }
    let parse = |text, column: &TableColumnMapping| Cell::parse(
        text, &column.field_type, column.currency.as_deref(), &column.display_name,
    );
    matches!((parse(a, from), parse(b, to)), (Ok(x), Ok(y)) if x.same_value(&y))
}

impl Columns {
    fn verify(
        &self, fields: &Fields, targets: &Fields, issued: &Value, draft: &Value, ids: &[i64],
    ) -> Result<(), Status> {
        // Documents hydrate collections by record id. Keep each newly inserted
        // id paired with the ordinal of its origin in the issued collection.
        let mut origins = ids.iter().enumerate().collect::<Vec<_>>();
        origins.sort_by_key(|(_, id)| **id);
        for (path, target) in targets {
            let from = &self.by_id[&leaf(&fields[path])];
            let to = &self.by_id[&leaf(target)];
            let mismatch = || copy_error(&from.display_name, &to.display_name);
            let check = |a, b, path: &[String]| {
                if same_value(from, to, value_at(a, path), value_at(b, path)) {
                    Ok(())
                } else {
                    Err(mismatch())
                }
            };
            if let Some(i) = path.iter().position(|key| key.ends_with("[]")) {
                let key = path[i].trim_end_matches("[]");
                let lines = |data| value_at(data, &path[..i])?.get(key)?.as_array();
                let a = lines(issued).filter(|rows| rows.len() == ids.len()).ok_or_else(mismatch)?;
                let b = lines(draft).filter(|rows| rows.len() == ids.len()).ok_or_else(mismatch)?;
                for ((origin, _), row) in origins.iter().zip(b) {
                    check(&a[*origin], row, &path[i + 1..])?;
                }
            } else {
                check(issued, draft, path)?;
            }
        }
        Ok(())
    }
}

/// Whether the field says anything, for a line field on any of the lines.
fn has_value(data: &Value, path: &[String]) -> bool {
    let Some(i) = path.iter().position(|key| key.ends_with("[]")) else {
        return !has_gap(data, path);
    };
    value_at(data, &path[..i])
        .and_then(|parent| parent.get(path[i].trim_end_matches("[]")))
        .and_then(Value::as_array)
        .is_some_and(|rows| rows.iter().any(|row| has_value(row, &path[i + 1..])))
}

/// Whether the value is empty, for a line field on any of the lines.
fn has_gap(data: &Value, path: &[String]) -> bool {
    let Some(i) = path.iter().position(|key| key.ends_with("[]")) else {
        return value_at(data, path).and_then(Value::as_str).is_none_or(str::is_empty);
    };
    value_at(data, &path[..i])
        .and_then(|parent| parent.get(path[i].trim_end_matches("[]")))
        .and_then(Value::as_array)
        .is_none_or(|rows| rows.is_empty() || rows.iter().any(|row| has_gap(row, &path[i + 1..])))
}

struct LinkPin {
    source_key: String,
    target_key: String,
    table: i64,
    output: Option<ProjectionPin>,
}

struct ProjectionPin {
    link: i64,
    copied_key: Option<String>,
    editable: bool,
}

struct CopyPlan<'a> {
    columns: &'a Columns,
    pairs: HashMap<i64, BindingPath>,
    pins: HashMap<i64, LinkPin>,
}

struct SavedRow {
    fields: Vec<row_history::Field>,
    positions: Positions,
    copied: Positions,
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
    if from.is_integer() && to == &FieldType::Text {
        return match value {
            Cell::Integer(value) => Ok(Cell::Text(value.to_string())),
            Cell::Empty => Ok(Cell::Empty),
            _ => Err(mismatch()),
        };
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
    Ok(SavedRow {
        fields: row_history::saved_fields(&saved, &columns, &visibility)?,
        positions, copied: copied_fields::saved_positions(&saved)?,
    })
}

fn same_trail(from: impl IntoIterator<Item = i64>, to: impl IntoIterator<Item = i64>) -> bool {
    from.into_iter().eq(to)
}

fn trail<'a>(binding: &'a BindingPath, projection: Option<&Projection>) -> impl Iterator<Item = i64> + 'a {
    projection.map(|p| p.source).into_iter().chain(binding.source.iter().map(|s| s.target.column))
}

impl<'a> CopyPlan<'a> {
    async fn new(
        connection: &mut PgConnection,
        source: i64,
        target: i64,
        fields: &Fields,
        targets: &Fields,
        columns: &'a Columns,
    ) -> Result<Self, Status> {
        let from_links = row_links(connection, source).await?;
        let to_links = row_links(connection, target).await?;
        let mut pairs = HashMap::new();
        let mut pins = HashMap::new();
        let mut add = |input: BindingPath, id: i64| -> Result<(), Status> {
            if pairs.get(&id).is_some_and(|old| old != &input) {
                return Err(copy_error(columns.name(leaf(&input)), columns.name(id)));
            }
            pairs.insert(id, input);
            Ok(())
        };
        for (key, to) in targets.iter().filter(|(_, b)| b.table == target) {
            let from = &fields[key];
            let incompatible = || copy_error(columns.name(leaf(from)), columns.name(leaf(to)));
            let left = columns.projections.get(&from.column);
            let right = columns.projections.get(&to.column);
            let a = left.map_or(from.column, |p| p.link);
            let b = right.map_or(to.column, |p| p.link);
            let required = right.is_some_and(|p| !p.editable);
            // Repeat links belong to the new document. Let insertion capture
            // their positions, even for projections that accept a manual value.
            if !columns.special.contains(&b) && (required || to_links.contains_key(&to.column)
                || (right.is_some() && from_links.contains_key(&a)))
            {
                let dest = to_links.get(&b).ok_or_else(incompatible)?;
                let src = from_links.get(&a).filter(|link| link.target == dest.target)
                    .ok_or_else(incompatible)?;
                let matches = same_trail(trail(from, left), trail(to, right));
                if (required || !to.source.is_empty()) && !matches {
                    return Err(incompatible());
                }
                add(BindingPath { table: source, column: a, source: Vec::new() }, b)?;
                if dest.mode == LinkMode::Copied {
                    pins.insert(b, LinkPin {
                        source_key: src.version_column.clone(), target_key: dest.version_column.clone(),
                        table: dest.target, output: None,
                    });
                }
                if matches && let Some(p) = right.filter(|p| p.mode == LinkMode::Copied) {
                    let output = &columns.by_id[&to.column].physical_name;
                    let copied = left.filter(|p| p.mode == LinkMode::Copied)
                        .map(|_| field_position_key(&src.version_column, &columns.by_id[&from.column].physical_name));
                    pins.insert(to.column, LinkPin {
                        source_key: src.version_column.clone(),
                        target_key: field_position_key(&dest.version_column, output),
                        table: dest.target,
                        output: Some(ProjectionPin { link: b, copied_key: copied, editable: p.editable }),
                    });
                    add(from.clone(), to.column)?;
                }
            }
            if !to_links.contains_key(&to.column) && columns.writable(to.column) {
                add(from.clone(), to.column)?;
            }
        }
        Ok(Self { columns, pairs, pins })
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
        'columns: for (id, from) in &self.pairs {
            let column = &self.columns.by_id[id];
            let name = &column.display_name;
            let missing = || copy_error(self.columns.name(leaf(from)), name);
            let mut current = saved;
            let mut field = current.fields.iter().find(|f| f.id == from.column).ok_or_else(missing)?;
            let mut route = Vec::new();
            let mut position: Option<LinkPosition> = None;
            for step in &from.source {
                route.push(field.id);
                let pin = match position {
                    Some(mut parent) => parent.links.remove(&step.version_column),
                    None => current.positions.get(&step.version_column).cloned(),
                };
                let id = match &pin {
                    Some(pin) if pin.table == step.target.table => pin.id,
                    Some(_) => return Err(copy_error(&field.name, name)),
                    None if field.value == Cell::Empty => {
                        row.insert(column.physical_name.clone(), Cell::Empty);
                        continue 'columns;
                    }
                    None => field.value.link_id().ok_or_else(|| copy_error(&field.name, name))?,
                };
                let source = linked_record(sources, origin, &route, step.target.table, id, pin.as_ref().map(|p| p.version))
                    .ok_or_else(|| copy_error(&field.name, name))?;
                let key = (step.target.table, id, source.row_version);
                let link_name = field.name.clone();
                current = match linked.entry(key) {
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
                field = current.fields.iter().find(|f| f.id == step.target.column).ok_or_else(missing)?;
            }
            let value = if let Some(cell) = position.as_ref().and_then(|pin| pin.cells.get(&field.physical)) {
                if cell.id != field.id || cell.field_type != field.field_type {
                    return Err(copy_error(&field.name, name));
                }
                let value = Cell::from_stored(cell.value.clone(), &cell.field_type, cell.currency(), &field.name)?;
                copy_value(field, &value, column)?
            } else {
                copy_value(field, &field.value, column)?
            };
            row.insert(column.physical_name.clone(), value);
        }
        let mut read = HashSet::new();
        for (id, pin) in &self.pins {
            let column = &self.columns.by_id[id];
            let link = pin.output.as_ref().map_or(id, |p| &p.link);
            let name = &self.columns.by_id[link].physical_name;
            let position = if let Some(key) = pin.output.as_ref().and_then(|p| p.copied_key.as_ref()) {
                saved.copied.get(key).or_else(|| saved.copied.get(&pin.source_key))
            } else {
                saved.positions.get(&pin.source_key)
            };
            let automatic = pin.output.as_ref().filter(|p| !p.editable)
                .and_then(|_| row.remove(&column.physical_name));
            let Some(target) = row.get(name).and_then(Cell::link_id) else { continue };
            let position = position.filter(|p| p.table == pin.table && p.id == target)
                .ok_or_else(|| copy_error(self.columns.name(leaf(&self.pairs[id])), &column.display_name))?;
            let mut pending = vec![position];
            while let Some(p) = pending.pop() {
                if read.insert(p.table) {
                    rbac::authorize_catalogue_read_on(connection, role, p.table).await?;
                }
                pending.extend(p.links.values());
            }
            if pin.output.is_some() {
                terms.copy_projection(pin.target_key.clone(), column.physical_name.clone(), position.clone(), automatic);
            } else {
                terms.restore_link(name.clone(), pin.target_key.clone(), position.clone());
            }
        }
        Ok((row, terms))
    }

    fn insert<'t>(
        &self, profile: &str, table: &str, actor: uuid::Uuid,
        data: HashMap<String, Cell>, terms: &'t copied_fields::Plan,
    ) -> TransactionalInsert<'t> {
        TransactionalInsert {
            profile_name: profile.into(),
            table_name: table.into(),
            row: IncomingRow::CreditNote { data: PhysicalRow::from_storage(data), terms },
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
                let column = match &node.source {
                    Source::Column { column, .. } if column.table_id == mapping.table.id
                        && self.columns.writable(column.id) => &self.columns.by_id[&column.id],
                    Source::Column { column, .. } | Source::Linked { column, .. } => {
                        return Err(copy_error(&column.name, &column.name));
                    }
                    _ => continue,
                };
                let name = &column.display_name;
                let value = Cell::parse(&text, &column.field_type, None, name)
                    .map_err(|_| copy_error(name, name))?;
                row.insert(column.physical_name.clone(), value);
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

fn collection_rows(sources: &[SourceRecord], table: i64) -> Vec<(usize, &SourceRecord)> {
    let mut rows = sources
        .iter()
        .enumerate()
        .filter(|(_, s)| s.table_def_id == table && s.via.is_none())
        .collect::<Vec<_>>();
    // Collection reads are live at Issue. Any other generation of the same
    // row came from an older COPIED link, even when it has no movement path.
    rows.sort_by_key(|(_, s)| (s.record_id, std::cmp::Reverse(s.row_version)));
    rows.dedup_by_key(|(_, s)| s.record_id);
    rows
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
        owner_name,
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
    let mut fields = binding_paths(&mut tx, schema, snapshot.template_version_id, issued_mapping.table.id)
        .await.map_err(documents::status)?;
    let mut targets = binding_paths(&mut tx, schema, version, mapping.table.id)
        .await.map_err(documents::status)?;
    let columns = Columns::load(&mut tx, &fields, &targets, &issued_mapping, &mapping).await?;
    let missing = columns.select(
        &mut fields, &mut targets, &issued_mapping, &mapping, items.table, line_table, &snapshot.data,
    );
    let header = CopyPlan::new(
        &mut tx,
        issued_mapping.table.id,
        mapping.table.id,
        &fields,
        &targets,
        &columns,
    )
    .await?;
    let lines = CopyPlan::new(
        &mut tx,
        items.table,
        line_table,
        &fields,
        &targets,
        &columns,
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
    let rows = collection_rows(&snapshot.source_records, items.table);
    for (origin, source) in rows {
        let saved = saved_fields(&mut tx, source).await?;
        let parent = saved.fields.iter().find(|field| field.physical == items.owner)
            .ok_or_else(|| copy_error(items.owner_name, owner_name))?;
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
    let draft: Value = sqlx::query_scalar(
        "SELECT s.data FROM doc_snapshots s
         JOIN doc_draft_cycles c ON c.schema_id = s.schema_id AND c.document_run_id = s.document_run_id
           AND c.last_revision = s.version_number
         WHERE s.schema_id = $1 AND s.template_version_id = $2 AND c.finalized_at IS NULL AND c.discarded_at IS NULL
           AND (s.source_records->0->>'table_def_id')::bigint = $3
           AND (s.source_records->0->>'record_id')::bigint = $4",
    ).bind(schema).bind(version).bind(mapping.table.id).bind(record_id)
        .fetch_optional(&mut *tx).await.map_err(internal)?.ok_or_else(invalid)?;
    columns.verify(&fields, &targets, &snapshot.data, &draft, &ids)?;
    // The credit note may fill a field on its own, by a script or a default.
    let not_copied = missing.into_iter()
        .filter(|(_, place)| place.as_ref().is_none_or(|path| has_gap(&draft, path)))
        .map(|(name, _)| name).collect::<BTreeSet<_>>().into_iter().collect();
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
        not_copied,
    })
}

#[cfg(all(test, unix))]
pub(super) async fn check_lookup_then_copy(db: &DatabaseContext, revision: &DocumentRevisionRequest) {
    let mut tx = db.begin().await.unwrap();
    let (invoice, _) = documents::invoice_revision_on(&mut tx, revision).await.unwrap();
    let mut sources = invoice.source_records;
    let root = &sources[0];
    let paths = binding_paths(&mut tx, invoice.schema_id, invoice.template_version_id, root.table_def_id).await.unwrap();
    let buyer = paths.values().find(|field| field.source.len() == 2).unwrap();
    let mut saved = saved_fields(&mut tx, root).await.unwrap();
    // An unpinned LOOKUP leaves the choice of customer version to the job.
    saved.positions.remove(&buyer.source[0].version_column);
    let mut other = sources.iter().find(|s| s.table_name == "customers").unwrap().clone();
    other.row_version = Some(other.row_version.unwrap() + 1);
    sources.push(other);
    let mut columns = Columns::default();
    let name = load_table_column_mappings(&mut *tx, buyer.source[1].target.table, &[]).await.unwrap()
        .into_iter().find(|c| c.id == leaf(buyer)).unwrap();
    let output = name.physical_name.clone();
    columns.by_id.insert(name.id, name);
    let plan = CopyPlan {
        columns: &columns, pairs: HashMap::from([(leaf(buyer), buyer.clone())]), pins: HashMap::new(),
    };
    let (row, _) = plan.copy(&mut tx, &sources, 0, &saved, "accountant").await.unwrap();
    assert_eq!(row[&output], Cell::Text("Smith".into()));
}

#[test]
fn credit_values_require_compatible_columns() {
    use serde_json::json;
    for (from, value, to, expected) in [
        (FieldType::Money, json!("3.50"), FieldType::Money, None),
        (FieldType::Int, json!(3), FieldType::Date, None),
        (FieldType::Int, json!(3), FieldType::Text, Some(Cell::Text("3".into()))),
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

#[test]
fn credit_collection_uses_the_line_at_issue_once() {
    let line = |record_id, version| SourceRecord {
        table_def_id: 2, record_id, row_version: Some(version), ..Default::default()
    };
    let sources = [line(8, 1), line(7, 3), line(8, 2), line(7, 1)];
    assert_eq!(collection_rows(&sources, 2), [(1, &sources[1]), (2, &sources[2])]);
}

#[test]
fn credit_projection_needs_the_entire_trail() {
    assert!(!same_trail([42, 17], [42]));
    assert!(same_trail([42], [42]));
}

#[test]
fn credit_compares_typed_lines_by_origin() {
    use serde_json::json;
    let mut columns = Columns::default();
    let mut fields = Fields::new();
    for (id, name, field_type) in [(1, "Quantity", FieldType::Numeric), (2, "Code", FieldType::Text)] {
        columns.by_id.insert(id, TableColumnMapping {
            id, ordinal: 1, physical_name: format!("col_{id}"), display_name: name.into(),
            currency: None, field_type, rounding: common::money::MoneyRounding::None,
            row_currency: Default::default(), generated_from_physical_column: None, generated_role: None,
        });
        fields.insert(vec!["items[]".into(), name.into()], BindingPath { table: 1, column: id, source: Vec::new() });
    }
    let issued = json!({"items": [{"Quantity":"1.0", "Code":"01"}, {"Quantity":"2", "Code":"02"}]});
    let mut draft = json!({"items": [{"Quantity":"2.00", "Code":"02"}, {"Quantity":"1", "Code":"01"}]});
    columns.verify(&fields, &fields, &issued, &draft, &[20, 10]).unwrap();
    draft["items"][1]["Code"] = json!("1");
    let error = columns.verify(&fields, &fields, &issued, &draft, &[20, 10]).unwrap_err();
    assert!(error.message().contains("Code"));
}
