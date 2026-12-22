//! Route both kinds of document through one account and seed credit notes from an issue.

use std::collections::{HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::{
    document_data::{DocumentRevisionRequest, SourceRecord},
    einvoicing::CreateCreditNoteResponse,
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
    cell::Cell,
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    link_paths::{LinkDisplayCache, row_links},
    row_data::PhysicalRow,
};
use crate::db::DatabaseContext;
use crate::documents::{self, DocumentDataSnapshotRow};
use crate::error::internal;
use crate::i18n;
use crate::modules::xml::{
    self,
    path::{Namespaces, Path},
    service::{Mapping, Source, mapping_on},
};
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::tables_data::operations::{
    computed_value::ComputedValues,
    post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction},
    row_history,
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

#[derive(PartialEq, Eq, Hash)]
enum Key {
    Design(Vec<String>),
    Xml(Path),
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Binding {
    table: i64,
    column: i64,
    linked: Option<i64>,
}

type Fields = HashMap<Key, Binding>;

async fn design(
    connection: &mut PgConnection,
    schema: i64,
    version: i64,
) -> Result<Fields, Status> {
    let rows = sqlx::query_as::<_, (String, i64, i64, Option<i64>)>(
        "SELECT field_path, table_definition_id, column_definition_id, source_column_definition_id
         FROM doc_bindings WHERE schema_id = $1 AND template_version_id = $2",
    )
    .bind(schema)
    .bind(version)
    .fetch_all(connection)
    .await
    .map_err(internal)?;
    rows.into_iter()
        .map(|(path, table, column, linked)| {
            Ok((
                Key::Design(path_segments(&path).map_err(internal)?),
                Binding {
                    table,
                    column,
                    linked,
                },
            ))
        })
        .collect()
}

fn xml_fields(mapping: &Mapping) -> Result<Fields, Status> {
    let mut fields = Fields::new();
    let namespaces = Namespaces::new(&mapping.namespaces).map_err(internal)?;
    for node in mapping.nodes.iter().filter(|n| n.direction.exports()) {
        let (column, linked) = match &node.source {
            Source::Column { column, .. } => (column, None),
            Source::Linked { via, column, .. } => (via, Some(column.id)),
            _ => continue,
        };
        let mut path = node.path.clone();
        for step in &mut path.elements {
            let name = &mut step.name;
            name.prefix = namespaces
                .element(name)
                .map_err(internal)?
                .unwrap_or_default();
            match (name.prefix.as_str(), name.local.as_str()) {
                (CAC, "CreditNoteLine") => name.local = "InvoiceLine".into(),
                (CBC, "CreditedQuantity") => name.local = "InvoicedQuantity".into(),
                _ => {}
            }
        }
        if let Some(name) = &mut path.attribute {
            name.prefix = namespaces
                .attribute(name)
                .map_err(internal)?
                .unwrap_or_default();
        }
        fields.insert(
            Key::Xml(path),
            Binding {
                table: column.table_id,
                column: column.id,
                linked,
            },
        );
    }
    Ok(fields)
}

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

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Input {
    Direct(i64),
    Linked { via: i64, table: i64, column: i64 },
}

struct CopyPlan {
    columns: Vec<TableColumnMapping>,
    pairs: Vec<(Input, i64)>,
}

async fn saved_fields(
    connection: &mut PgConnection,
    source: &SourceRecord,
) -> Result<Vec<row_history::Field>, Status> {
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
    row_history::saved_fields(&saved, &columns, &visibility)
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
        let mut columns = load_table_column_mappings(&mut *connection, target, &[])
            .await
            .map_err(internal)?;
        let mut skip = crate::modules::vat::calculated_columns(connection, target).await?;
        skip.extend(
            sqlx::query_scalar::<_, String>(
                "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1",
            )
            .bind(target)
            .fetch_all(&mut *connection)
            .await
            .map_err(internal)?,
        );
        let projections = sqlx::query_as::<_, (i64, i64, bool)>(
            "SELECT p.output_column_id, p.link_column_id, p.overridable FROM table_definition_link_projections p
             JOIN table_definition_columns c ON c.id = p.output_column_id
             WHERE c.table_definition_id IN ($1, $2)",
        ).bind(source).bind(target).fetch_all(&mut *connection).await.map_err(internal)?;
        let projection = |id| {
            projections
                .iter()
                .find(|(output, _, _)| *output == id)
                .map(|(_, link, _)| *link)
        };
        // The invoice number and calculated totals must never become inputs,
        // even when a design binds the same column at several paths.
        let mut ignored = HashSet::new();
        for node in &mapping.nodes {
            if let Source::Column { column, .. } = &node.source
                && (matches_path(mapping, &node.path, &[(CBC, "ID")])
                    || node.path.elements.iter().any(|e| {
                        e.name.local == "LegalMonetaryTotal" || e.name.local == "TaxTotal"
                    }))
            {
                ignored.insert(column.id);
            }
        }
        columns.retain(|c| {
            c.accepts_record_input()
                && !skip.contains(&c.physical_name)
                && !ignored.contains(&c.id)
                && !common::system_column::is_system_column(&c.physical_name)
                && !projections
                    .iter()
                    .any(|(output, _, editable)| *output == c.id && !editable)
        });
        let from_links = row_links(connection, source).await?;
        let to_links = row_links(connection, target).await?;
        let mut matches: HashMap<i64, HashSet<Input>> = HashMap::new();
        for (key, to) in targets.iter().filter(|(_, b)| b.table == target) {
            let Some(from) = fields.get(key).filter(|b| b.table == source) else {
                continue;
            };
            if from.linked.is_none()
                && to.linked.is_none()
                && !to_links.contains_key(&to.column)
                && !from_links.contains_key(&from.column)
            {
                matches
                    .entry(to.column)
                    .or_default()
                    .insert(Input::Direct(from.column));
            } else if let Some(column) = from.linked
                && let Some(link) = from_links.get(&from.column)
                && to.linked.is_none()
                && !to_links.contains_key(&to.column)
            {
                matches.entry(to.column).or_default().insert(Input::Linked {
                    via: from.column,
                    table: link.target,
                    column,
                });
            }
            let a = projection(from.column).unwrap_or(from.column);
            let b = projection(to.column).unwrap_or(to.column);
            if let (Some(left), Some(right)) = (from_links.get(&a), to_links.get(&b))
                && left.target == right.target
            {
                matches.entry(b).or_default().insert(Input::Direct(a));
            }
        }
        // Multiple paths can converge on one column. Only copy it when all
        // matches point to the same input.
        let pairs = matches
            .into_iter()
            .filter_map(|(to, from)| {
                let mut inputs = from.into_iter();
                let input = inputs.next()?;
                inputs.next().is_none().then_some((input, to))
            })
            .collect();
        Ok(Self { columns, pairs })
    }

    async fn copy(
        &self,
        connection: &mut PgConnection,
        sources: &[SourceRecord],
        fields: &[row_history::Field],
    ) -> Result<HashMap<String, Cell>, Status> {
        let mut row = HashMap::new();
        let mut linked = HashMap::new();
        for (from, to) in &self.pairs {
            let field = match *from {
                Input::Direct(id) => fields.iter().find(|f| f.id == id),
                Input::Linked { via, table, column } => {
                    let Some(id) = fields
                        .iter()
                        .find(|f| f.id == via)
                        .and_then(|f| f.value.link_id())
                    else {
                        continue;
                    };
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        linked.entry((table, id))
                    {
                        let mut candidates = sources
                            .iter()
                            .filter(|s| s.table_def_id == table && s.record_id == id);
                        let Some(source) =
                            candidates.next().filter(|_| candidates.next().is_none())
                        else {
                            continue;
                        };
                        entry.insert(saved_fields(connection, source).await?);
                    }
                    linked[&(table, id)].iter().find(|f| f.id == column)
                }
            };
            let Some(field) = field else { continue };
            let Some(column) = self.columns.iter().find(|c| c.id == *to) else {
                continue;
            };
            if let Cell::Money(value) = &field.value
                && column
                    .currency
                    .as_deref()
                    .is_some_and(|c| c != value.currency().iso_alpha_code)
            {
                continue;
            }
            if field.field_type == column.field_type
                || matches!(
                    (&field.field_type, &column.field_type),
                    (FieldType::Link(_), FieldType::Link(_))
                )
            {
                row.insert(column.physical_name.clone(), field.value.clone());
            }
        }
        Ok(row)
    }

    fn reference(
        &self,
        mapping: &Mapping,
        original: &correction::Original,
        row: &mut HashMap<String, Cell>,
    ) -> Result<(), Status> {
        let reference = [(CAC, "BillingReference"), (CAC, "InvoiceDocumentReference")];
        for node in mapping.nodes.iter().filter(|n| n.direction.exports()) {
            let Source::Column { column, .. } = &node.source else {
                continue;
            };
            let Some(target) = self.columns.iter().find(|c| c.id == column.id) else {
                continue;
            };
            let text = if matches_path(mapping, &node.path, &[(CBC, "CreditNoteTypeCode")]) {
                "381".into()
            } else if matches_path(
                mapping,
                &node.path,
                &[reference[0], reference[1], (CBC, "ID")],
            ) {
                original.number.clone()
            } else if matches_path(
                mapping,
                &node.path,
                &[reference[0], reference[1], (CBC, "IssueDate")],
            ) {
                original.issue_date.to_string()
            } else {
                continue;
            };
            row.insert(
                column.physical.clone(),
                Cell::parse(&text, &target.field_type, None, &target.display_name)?,
            );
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
    let profile = &revision.profile_name;
    let mut tx = db.begin().await.map_err(internal)?;
    // The inserts can run aggregate scripts and must see the same owner and mapping.
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    let schema = service::require_enabled(&mut tx, profile).await?;
    let (snapshot, issue) = documents::invoice_revision_on(&mut tx, revision)
        .await
        .map_err(documents::status)?;
    let invalid = || i18n::status(Code::FailedPrecondition, "server-credit-issued");
    let tables: HashSet<_> = snapshot
        .source_records
        .iter()
        .map(|s| s.table_def_id)
        .collect();
    for table in tables {
        rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
    }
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
    let (fields, targets) = if versions.is_empty() {
        (xml_fields(&issued_mapping)?, xml_fields(&mapping)?)
    } else {
        let version = match versions.as_slice() {
            [only] => *only,
            _ if versions.contains(&snapshot.template_version_id) => snapshot.template_version_id,
            _ => {
                return Err(i18n::status(
                    Code::FailedPrecondition,
                    "server-credit-design",
                ));
            }
        };
        (
            design(&mut tx, schema, snapshot.template_version_id).await?,
            design(&mut tx, schema, version).await?,
        )
    };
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
    let fields = saved_fields(&mut tx, root).await?;
    let owner_id = match items.via {
        Some(id) => fields
            .iter()
            .find(|field| field.id == id)
            .and_then(|f| f.value.link_id())
            .ok_or_else(invalid)?,
        None => root.record_id,
    };
    let mut row = header
        .copy(&mut tx, &snapshot.source_records, &fields)
        .await?;
    header.reference(&mapping, &original, &mut row)?;
    let insert = |table: &str, data| TransactionalInsert {
        profile_name: profile.clone(),
        table_name: table.into(),
        row: IncomingRow::MappedInputs(PhysicalRow::from_storage(data)),
        computed: ComputedValues::Server,
        actor: writer.actor,
        user_timezone: writer.timezone.clone(),
        phone_country: None,
    };
    let mut cache = LinkDisplayCache::new();
    let record_id = insert_row_in_transaction(
        db,
        &mut tx,
        insert(&mapping.table.name, row),
        indexer,
        &mut cache,
    )
    .await?
    .inserted_id;
    let mut ids = Vec::new();
    let mut rows = snapshot
        .source_records
        .iter()
        .filter(|s| s.table_def_id == items.table && s.via.is_none())
        .collect::<Vec<_>>();
    rows.sort_by_key(|s| s.record_id);
    for source in rows {
        let fields = saved_fields(&mut tx, source).await?;
        if !fields
            .iter()
            .any(|field| field.physical == items.owner && field.value.link_id() == Some(owner_id))
        {
            continue;
        }
        let mut row = lines
            .copy(&mut tx, &snapshot.source_records, &fields)
            .await?;
        row.insert(
            owner.to_owned(),
            Cell::Link {
                id: record_id,
                version: None,
            },
        );
        ids.push(
            insert_row_in_transaction(db, &mut tx, insert(line_name, row), indexer, &mut cache)
                .await?
                .inserted_id,
        );
    }
    if ids.is_empty() {
        return Err(invalid());
    }
    crate::modules::vat::commit(tx, Some(writer.actor)).await?;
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
