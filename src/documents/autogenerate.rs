use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;

use anyhow::{Result, bail, ensure};
use common::catalog_storage::HistoryPolicy;
use common::field_type::FieldType;
use common::proto::kompress::document_data::{
    PrepareDocumentRequest, PrepareDocumentResponse, SourceLink, SourcePath, SourceRecord,
};
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction, postgres::PgRow};
use tonic::Status;

use crate::capabilities::contracts::RowContext;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::collection_route::{CollectionRoute, RouteCheck, collection_route, required_columns};
use crate::catalog::shared::link_paths;
use crate::catalog::shared::table_source::{load, quote};
use crate::tables_data::row_locks;

use super::{repo, templates};

mod invoice_xml;
pub(crate) use invoice_xml::render_invoice_xml;

struct Binding {
    scope: String,
    relative: String,
    column: i64,
    // XML still maps the local scalar. Only the source trail starts at the link.
    lookup: Option<(i64, Vec<SourceStep>)>,
    source: Vec<SourceStep>,
}

impl Binding {
    fn sources(&self) -> impl Iterator<Item = &SourceStep> {
        self.source.iter().chain(self.lookup.iter().flat_map(|(_, steps)| steps))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SourceStep {
    pub target: repo::SourceColumn,
    pub version_column: String,
    copied: bool,
}

struct Scope {
    table: i64,
    parent: String,
    key: String,
}

impl Scope {
    fn collection(table: i64, path: &str, parent: String) -> Result<Self> {
        let key = relative_path(path, &parent)?.trim_end_matches("[]").to_owned();
        Ok(Self { table, parent, key })
    }
}

pub(crate) async fn row_written(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    generate(tx, context)
        .await
        .map_err(|error| match error.downcast::<Status>() {
            Ok(status) => status,
            Err(error) => crate::error::internal(error),
        })
}

async fn generate(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, ()>,
) -> Result<()> {
    let Some(record) = context.record_id else {
        return Ok(());
    };
    let table = context.table.table_definition_id;
    let enabled = sqlx::query!(
        "SELECT applied_template_version_id, root_table_definition_id FROM active_templates
         WHERE schema_id = $1 AND (root_table_definition_id = $2
             OR EXISTS (SELECT 1 FROM table_definitions WHERE deleted = FALSE AND id = $2 AND root_table_definition_id = active_templates.root_table_definition_id))
         ORDER BY root_table_definition_id, applied_template_version_id",
        context.table.schema_id,
        table,
    )
    .fetch_all(&mut **tx)
    .await?;
    if enabled.is_empty() {
        return Ok(());
    }
    let profile = repo::profile_context(tx, context.table.profile_name).await?;
    for enabled in enabled {
        let template_id = enabled.applied_template_version_id;
        let root = enabled.root_table_definition_id;
        let plan = load_plan(tx, profile.schema_id, template_id, root, MoneyOutput::Text).await?;
        let scopes = &plan.scopes;
        let links = &plan.links;
        // The invoices this write touches: the one the row belongs to now and,
        // for a line moved to another invoice, the one it left.
        let mut roots = BTreeSet::new();
        if table == root {
            roots.insert(record);
        } else {
            let matches: Vec<_> = scopes
                .iter()
                .filter(|(_, scope)| scope.table == table)
                .collect();
            // A family table no field reads from has nothing to change.
            if matches.is_empty() {
                continue;
            }
            ensure!(matches.len() == 1, "Written table has no unique binding scope");
            let path = matches[0].0.as_str();
            let scope = &scopes[path];
            if let Some(root_record) = root_of(tx, scopes, links, path, record).await? {
                roots.insert(root_record);
            }
            let left = context
                .previous
                .and_then(|row| row.get(&links[path].link))
                .and_then(row_locks::linked_row_id);
            if let Some(parent) = left
                && let Some(root_record) =
                    root_of(tx, scopes, links, &scope.parent, parent).await?
            {
                roots.insert(root_record);
            }
        }
        let qualified = load(&mut **tx, root).await?.read_sql();
        for root_record in roots {
            // Lock the root so concurrent writes of one invoice create only one document.
            let deleted: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT deleted FROM {qualified} WHERE id = $1 FOR UPDATE"
            )))
            .bind(root_record)
            .fetch_optional(&mut **tx)
            .await?;
            if deleted != Some(false) {
                continue;
            }
            let run: Option<i64> = sqlx::query_scalar(
                "SELECT run.id FROM doc_runs run
                 JOIN LATERAL (
                     SELECT template_version_id, source_records FROM doc_snapshots
                     WHERE document_run_id = run.id AND schema_id = run.schema_id
                     ORDER BY version_number DESC LIMIT 1
                 ) snapshot ON TRUE
                 JOIN doc_versions saved ON saved.id = snapshot.template_version_id
                 JOIN doc_versions applied ON applied.id = $2 AND applied.template_id = saved.template_id
                 WHERE run.schema_id = $1
                   AND (snapshot.source_records->0->>'table_def_id')::bigint = $3
                   AND (snapshot.source_records->0->>'record_id')::bigint = $4
                 ORDER BY run.id LIMIT 1 FOR UPDATE OF run",
            )
            .bind(profile.schema_id)
            .bind(template_id)
            .bind(root)
            .bind(root_record)
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(run) = run {
                let head = repo::snapshot_on(tx, &profile, run, repo::SnapshotSelection::Working)
                    .await?.ok_or_else(|| anyhow::anyhow!("Document snapshot is missing"))?;
                // A change of profile default never silently changes an existing document.
                let version = head.template_version_id;
                if version == template_id {
                    if held_since_issue(tx, &head).await? {
                        continue;
                    }
                    let (data, sources) = prepare_data(tx, &plan, root_record).await?;
                    update_draft(tx, &profile, &head, version, data, sources, context.actor_id).await?;
                } else {
                    refresh(tx, &profile, &head, version, context.actor_id).await?;
                }
            } else {
                let (data, sources) = prepare_data(tx, &plan, root_record).await?;
                validate(tx, template_id, &data).await?;
                let run = sqlx::query_scalar!(
                    "INSERT INTO doc_runs (created_by, schema_id) VALUES ($1, $2) RETURNING id",
                    context.actor_id, profile.schema_id,
                ).fetch_one(&mut **tx).await?;
                repo::insert_snapshot(tx, &profile, run, 1, template_id, &sources, &data, context.actor_id).await?;
            }
        }
    }
    Ok(())
}

async fn validate(tx: &mut Transaction<'_, Postgres>, template: i64, data: &Value) -> Result<()> {
    let template = templates::get_on(tx, template).await?
        .ok_or_else(|| anyhow::anyhow!("Document template is missing"))?;
    repo::validate_data(&template, data)
}

fn matches_input(
    snapshot: &repo::DocumentDataSnapshotRow,
    template: i64,
    data: &Value,
    sources: &DocumentSources,
) -> bool {
    // Issuance adds version numbers to the same records without changing the preview.
    snapshot.template_version_id == template && &snapshot.data == data
        && snapshot.source_records.len() == sources.records.len()
        && snapshot.source_records.iter().zip(&sources.records).all(|(a, b)| {
            a.table_def_id == b.table_def_id && a.record_id == b.record_id
                && a.collection_link_column_id == b.collection_link_column_id && match (&a.via, &b.via) {
                (Some(a), Some(b)) => {
                    // A display alias change alone does not create another draft.
                    a.origin_index == b.origin_index && a.position_version == b.position_version
                        && a.movement_digest == b.movement_digest
                        && a.links.iter().map(|l| l.column_id).eq(b.links.iter().map(|l| l.column_id))
                }
                (None, None) => true,
                _ => false,
            }
        })
}

async fn update_draft(
    tx: &mut Transaction<'_, Postgres>,
    profile: &repo::ProfileContext,
    head: &repo::DocumentDataSnapshotRow,
    template: i64,
    data: Value,
    sources: DocumentSources,
    actor: Option<uuid::Uuid>,
) -> Result<repo::DocumentDataSnapshotRow> {
    if matches_input(head, template, &data, &sources) {
        return Ok(head.clone());
    }
    let run = head.document_run_id;
    if head.state == repo::DocumentState::Draft && head.document_version > 1 {
        let issued = repo::snapshot_on(tx, profile, run, repo::SnapshotSelection::Current)
            .await?.ok_or_else(|| anyhow::anyhow!("Document issue is missing"))?;
        if matches_input(&issued, template, &data, &sources) {
            repo::retire_draft(tx, profile, head).await?;
            return repo::snapshot_on(tx, profile, run, repo::SnapshotSelection::Current)
                .await?.ok_or_else(|| anyhow::anyhow!("Document issue is missing"));
        }
    }
    validate(tx, template, &data).await?;
    let revision = repo::next_draft_revision(tx, profile, head).await?;
    repo::insert_snapshot(tx, profile, run, revision, template, &sources, &data, actor).await
}

async fn current_data(
    tx: &mut Transaction<'_, Postgres>,
    profile: &repo::ProfileContext,
    head: &repo::DocumentDataSnapshotRow,
    template: i64,
) -> Result<(Value, DocumentSources)> {
    let root = head.source_records.first().ok_or_else(|| anyhow::anyhow!("Missing document root"))?;
    let plan = load_plan(tx, profile.schema_id, template, root.table_def_id, MoneyOutput::Text).await?;
    prepare_data(tx, &plan, root.record_id).await
}

pub(super) async fn refresh(
    tx: &mut Transaction<'_, Postgres>,
    profile: &repo::ProfileContext,
    head: &repo::DocumentDataSnapshotRow,
    template: i64,
    actor: Option<uuid::Uuid>,
) -> Result<repo::DocumentDataSnapshotRow> {
    if held_since_issue(tx, head).await? {
        return Ok(head.clone());
    }
    let (data, sources) = current_data(tx, profile, head, template).await?;
    update_draft(tx, profile, head, template, data, sources, actor).await
}

/// The run is locked. Avoid waiting on a writer that already holds an invoice
/// or line and is about to refresh this same run. Never issue a stale preview.
pub(super) async fn preserve_reviewed_sources(
    tx: &mut Transaction<'_, Postgres>,
    profile: &repo::ProfileContext,
    draft: &repo::DocumentDataSnapshotRow,
    actor: uuid::Uuid,
    invoice: Option<&crate::modules::einvoicing::InvoiceIssue>,
) -> Result<Option<Vec<SourceRecord>>> {
    use crate::catalog::shared::table_resolution::resolve_visible_table;
    use crate::tables_data::operations::row_versioning::preserve_row_in_tx;

    let stale = || crate::i18n::status(tonic::Code::Aborted, "server-eaf7a715ee6a");
    let mut tables = BTreeMap::new();
    let mut locked = HashSet::new();
    for record in &draft.source_records {
        let table = record.table_def_id;
        if !tables.contains_key(&table) {
            let target = resolve_visible_table(&mut **tx, &profile.profile_name, &record.table_name).await?;
            if target.table_definition_id != table || target.schema_name != record.profile_name {
                return Err(stale().into());
            }
            tables.insert(table, (target, load(&mut **tx, table).await?));
        }
        let (_, source) = &tables[&table];
        if record.row_version.is_some() || !locked.insert((table, record.record_id)) {
            continue;
        }
        let sql = format!("SELECT id FROM {} WHERE id = $1 AND {} FOR UPDATE NOWAIT",
            source.physical_relation(), source.scope_predicate());
        let result = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(record.record_id)
            .fetch_optional(&mut **tx).await;
        match result {
            Err(error) if error.as_database_error().and_then(|db| db.code()).as_deref() == Some("55P03") => {
                return Err(stale().into());
            }
            result => { result?.ok_or_else(stale)?; }
        }
    }
    let (data, sources) = current_data(tx, profile, draft, draft.template_version_id).await?;
    if !matches_input(draft, draft.template_version_id, &data, &sources) {
        // Persist the replacement preview without issuing or allocating any
        // record or template versions. The user must review this revision.
        update_draft(tx, profile, draft, draft.template_version_id, data, sources, Some(actor)).await?;
        return Ok(None);
    }
    let mut records = if let Some(invoice) = invoice {
        let root = sources.records.first().ok_or_else(stale)?;
        let (_, source) = &tables[&root.table_def_id];
        if let Some(problem) = crate::modules::vat::review_problem(tx, root).await? { return Err(problem.into()); }
        invoice.lock_source(tx, root, source, actor).await?;
        // A projected LOOKUP may read a row outside the template's direct
        // sources. Verify the values captured by Lock before saving versions.
        let (captured, links) = current_data(tx, profile, draft, draft.template_version_id).await?;
        let identity = |row: &SourceRecord| (row.table_def_id, row.record_id);
        let reviewed = sources.records.iter().map(identity).collect::<HashSet<_>>();
        if captured != data || links.records.iter().map(identity).collect::<HashSet<_>>() != reviewed {
            return Err(stale().into());
        }
        links.records
    } else {
        sources.records
    };
    let mut preserved = HashMap::new();
    for record in &mut records {
        let (target, source) = &tables[&record.table_def_id];
        // COPIED references can already name an earlier immutable version.
        // Current-only module data stays in the document's frozen input.
        if record.row_version.is_none() && source.history() == HistoryPolicy::ManagedVersions {
            let key = (record.table_def_id, record.record_id);
            record.row_version = Some(match preserved.get(&key) {
                Some(&version) => version,
                None => {
                    let version = preserve_row_in_tx(tx, target, source, record.record_id, actor).await?;
                    preserved.insert(key, version);
                    version
                }
            });
        }
    }
    Ok(Some(records))
}

async fn held_since_issue(
    tx: &mut Transaction<'_, Postgres>,
    head: &repo::DocumentDataSnapshotRow,
) -> Result<bool> {
    let (Some(at), Some(root)) = (head.finalized_at, head.source_records.first()) else {
        return Ok(false);
    };
    use jiff_sqlx::ToSqlx;
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_row_locks
                        WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3 AND held_since <= $4)",
    ).bind(head.schema_id).bind(root.table_def_id).bind(root.record_id).bind(at.to_sqlx())
        .fetch_one(&mut **tx).await?)
}

/// A continuous issue lock fixes the input. Otherwise use the same live
/// comparison as Issue, without replacing the draft during review.
pub(crate) async fn source_problem(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &repo::DocumentDataSnapshotRow,
) -> Result<Option<tonic::Status>> {
    if held_since_issue(tx, snapshot).await? {
        return Ok(None);
    }
    let profile = repo::profile_context(tx, &snapshot.profile_name).await?;
    let (data, sources) = current_data(tx, &profile, snapshot, snapshot.template_version_id).await?;
    Ok((!matches_input(snapshot, snapshot.template_version_id, &data, &sources)).then(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-source-changed")
    }))
}

#[derive(Clone, Copy)]
enum MoneyOutput {
    Text,
    WithCurrency,
}

struct DocumentPlan {
    money: MoneyOutput,
    scopes: BTreeMap<String, Scope>,
    links: BTreeMap<String, CollectionRoute>,
    bindings: Vec<Binding>,
}

impl DocumentPlan {
    fn source_tables(&self) -> HashSet<i64> {
        self.scopes.values().map(|scope| scope.table)
            .chain(self.bindings.iter().flat_map(|binding| binding.sources().map(|source| source.target.table)))
            .chain(self.links.values().filter_map(|route| route.via.as_ref().map(|via| via.table)))
            .collect()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct BindingPath {
    pub table: i64,
    pub column: i64,
    pub source: Vec<SourceStep>,
}

/// A directly bound projection already has its effective value in the saved
/// row. Only explicit linked bindings need to traverse the issued sources.
pub(crate) async fn binding_paths(
    tx: &mut sqlx::PgConnection, schema: i64, version: i64, root: i64,
) -> Result<HashMap<Vec<String>, BindingPath>> {
    let plan = load_plan(tx, schema, version, root, MoneyOutput::Text).await?;
    plan.bindings.into_iter().map(|binding| {
        let path = if binding.scope.is_empty() {
            binding.relative
        } else {
            format!("{}.{}", binding.scope, binding.relative)
        };
        Ok((common::typst_contract::path_segments(&path)?, BindingPath {
            table: plan.scopes[&binding.scope].table,
            column: binding.column,
            source: binding.source,
        }))
    }).collect()
}

pub(super) async fn source_tables(
    tx: &mut sqlx::PgConnection,
    schema: i64,
    version: i64,
    root: i64,
) -> Result<HashSet<i64>> {
    Ok(load_plan(tx, schema, version, root, MoneyOutput::Text).await?.source_tables())
}

pub(super) async fn active_routes(
    db: &mut sqlx::PgConnection,
    table: i64,
    check: RouteCheck,
) -> Result<Vec<CollectionRoute>, Status> {
    let tables = check.tables(db, table).await?;
    // A nested collection with no fields of its own can be inferred from its family.
    let designs = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT t.schema_id, t.applied_template_version_id, t.root_table_definition_id
         FROM active_templates t
         WHERE EXISTS (
             SELECT 1 FROM doc_bindings b WHERE b.schema_id = t.schema_id
               AND b.template_version_id = t.applied_template_version_id AND b.field_path LIKE '%[]%'
               AND (t.root_table_definition_id = ANY($1) OR b.table_definition_id = ANY($1)
                    OR (b.field_path LIKE '%[]%[]%' AND EXISTS (
                        SELECT 1 FROM table_definitions child WHERE child.id = ANY($1)
                          AND child.root_table_definition_id = t.root_table_definition_id))))",
    ).bind(&tables).fetch_all(&mut *db).await.map_err(crate::error::internal)?;
    let mut routes = Vec::new();
    for (schema, version, root) in designs {
        let plan = load_plan(db, schema, version, root, MoneyOutput::Text).await.map_err(repo::status);
        if let Some(plan) = check.resolve(plan)? {
            routes.extend(plan.links.into_values());
        }
    }
    Ok(routes)
}

async fn load_plan(
    tx: &mut sqlx::PgConnection,
    schema_id: i64,
    template_id: i64,
    root: i64,
    money: MoneyOutput,
) -> Result<DocumentPlan> {
    let rows = sqlx::query!(
        r#"SELECT b.field_path, b.table_definition_id, b.column_definition_id,
                  b.source_table_definition_id, b.source_column_definition_id
           FROM doc_bindings b
           WHERE b.schema_id = $1 AND b.template_version_id = $2 ORDER BY b.ordinal"#,
        schema_id,
        template_id,
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut scopes = BTreeMap::new();
    scopes.insert(
        String::new(),
        Scope {
            table: root,
            parent: String::new(),
            key: String::new(),
        },
    );
    let mut bindings = Vec::new();
    let mut links_by_table = HashMap::new();
    let columns = rows.iter().map(|row| row.column_definition_id).collect::<Vec<_>>();
    let lookups = repo::lookup_inputs(tx, &columns).await?;
    for row in rows {
        let path: String = row.field_path;
        let collections = common::typst_contract::collection_paths(&path)?;
        let scope = collections.last().cloned().unwrap_or_default();
        let relative = relative_path(&path, &scope)?.to_owned();
        if let Some(previous) = scopes.get(&scope) {
            ensure!(previous.table == row.table_definition_id, "Binding scope has conflicting tables");
        } else {
            let parent = collections.iter().rev().nth(1).cloned().unwrap_or_default();
            scopes.insert(scope.clone(), Scope::collection(row.table_definition_id, &scope, parent)?);
        }
        let source_table: Option<i64> = row.source_table_definition_id;
        let source_column: Option<i64> = row.source_column_definition_id;
        let source = match (source_table, source_column) {
            (Some(table), Some(column)) => {
                let route = repo::linked_path(tx, schema_id, &path, repo::SourceColumn { table, column }).await?;
                let mut steps = Vec::with_capacity(route.len());
                let mut owner = repo::SourceColumn { table: row.table_definition_id, column: row.column_definition_id };
                let mut frozen = false;
                for target in route {
                    // Resolve the mode once per path, even for a collection with many rows.
                    if let std::collections::hash_map::Entry::Vacant(entry) = links_by_table.entry(owner.table) {
                        entry.insert(link_paths::row_links(tx, owner.table).await?);
                    }
                    let link = links_by_table[&owner.table].get(&owner.column)
                        .filter(|link| link.target == target.table)
                        .ok_or_else(|| crate::i18n::status_args(
                            tonic::Code::FailedPrecondition, "server-template-c84faf41eb59",
                            &[("v0", path.clone())],
                        ))?;
                    frozen = link_paths::frozen_link(link.mode, frozen);
                    steps.push(SourceStep { target, version_column: link.version_column.clone(), copied: frozen });
                    owner = target;
                }
                steps
            }
            (None, None) => Vec::new(),
            _ => bail!("Incomplete linked document binding"),
        };
        // Each live projection reads the next stored link. Keep the final
        // scalar bound locally for XML, and record every row used to read it.
        let mut lookup = None;
        if let Some(first) = lookups.get(&row.column_definition_id) {
            let mut steps = Vec::new();
            let mut input = first;
            loop {
                ensure!(steps.len() < 2 * lookups.len(), "Circular document lookup");
                // A projected link has no stored position of its own. Follow both
                // physical links so the parent and its linked row are pinned.
                if let Some((target, version)) = &input.via {
                    steps.push(SourceStep { target: *target, version_column: version.clone(), copied: false });
                }
                let next = lookups.get(&input.target.column);
                steps.push(SourceStep {
                    target: repo::SourceColumn {
                        table: input.target.table,
                        column: next.map_or(input.target.column, |next| next.link),
                    },
                    version_column: input.version_column.clone(),
                    copied: false,
                });
                let Some(next) = next else { break };
                input = next;
            }
            lookup = Some((first.link, steps));
        }
        bindings.push(Binding {
            scope,
            relative,
            column: row.column_definition_id,
            lookup,
            source,
        });
    }
    let mut links = BTreeMap::new();
    let mut pending = scopes.keys().filter(|path| !path.is_empty()).cloned().collect::<Vec<_>>();
    while let Some(path) = pending.pop() {
        let scope = &scopes[&path];
        let parent = scope.parent.clone();
        let expected = scopes.get(&parent).map(|scope| scope.table);
        let table = match expected {
            Some(table) => table,
            None => inferred_scope_table(tx, scope.table, root).await?,
        };
        links.insert(path, collection_route(tx, scope.table, table).await?);
        // A collection containing only subcollections has no binding of its own.
        if expected.is_none() {
            let ancestor = common::typst_contract::collection_paths(&parent)?
                .into_iter().rev().nth(1).unwrap_or_default();
            scopes.insert(parent.clone(), Scope::collection(table, &parent, ancestor)?);
            pending.push(parent);
        }
    }
    Ok(DocumentPlan { money, scopes, links, bindings })
}

// Two lines can read different movements on the same business version.
// Several fields on a single line can share the exact same link.
#[derive(PartialEq, Eq, Hash)]
struct SourceIdentity {
    table: i64,
    record: i64,
    row_version: Option<i64>,
    via: Option<(u32, Vec<i64>)>,
}

#[derive(Default)]
pub(super) struct DocumentSources {
    pub(super) records: Vec<SourceRecord>,
    seen: HashMap<SourceIdentity, u32>,
    // A nested column need not be part of a link label or projection. Protect
    // the versions a saved draft actually reads through a COPIED ancestor.
    pub(super) copied: BTreeSet<(i64, i64, i64)>,
}

async fn prepare_data(
    tx: &mut Transaction<'_, Postgres>,
    plan: &DocumentPlan,
    record: i64,
) -> Result<(Value, DocumentSources)> {
    crate::modules::vat::prepare(tx, plan.scopes[""].table, record).await?;
    let mut sources = DocumentSources::default();
    let data = hydrate(tx, "", record, plan, &mut sources).await?;
    repo::validate_source_limits(&sources.records)?;
    Ok((data, sources))
}

pub(super) async fn prepare_document(
    db: &sqlx::PgPool,
    role: &str,
    request: PrepareDocumentRequest,
) -> Result<PrepareDocumentResponse> {
    if request.record_id <= 0 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-57d4f5dfa7bf").into());
    }
    let mut tx = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *tx).await?;
    let profile = repo::profile_context(&mut tx, &request.profile_name).await?;
    let version = request.expected_template_version_id;
    let root = repo::enabled_root(&mut tx, &profile, &request.template_name, version).await?;
    crate::auth::rbac::authorize_catalogue_read_on(&mut tx, role, root).await?;
    // The editable Typst input carries currency alongside the amount.
    let money = match profile.format {
        super::DocumentFormat::PlainText => MoneyOutput::Text,
        super::DocumentFormat::Typst => MoneyOutput::WithCurrency,
    };
    let plan = load_plan(&mut tx, profile.schema_id, version, root, money).await?;
    let tables: HashSet<_> = plan.scopes.values().map(|scope| scope.table).collect();
    for table in plan.source_tables() {
        if table != root {
            crate::auth::rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
        }
    }
    let template = templates::get_on(&mut tx, version).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    repo::ensure_format(&profile, &template)?;
    let (data, sources) = prepare_data(&mut tx, &plan, request.record_id).await?;
    let source_records = sources.records;
    repo::validate_data(&template, &data)?;
    let collection_rows = source_records.iter().skip(1)
        .filter(|source| tables.contains(&source.table_def_id)).count();
    let linked_records = source_records.len() - 1 - collection_rows;
    tx.commit().await?;
    Ok(PrepareDocumentResponse {
        data_json: serde_json::to_string(&data)?,
        source_records,
        collection_rows: collection_rows as u32,
        linked_records: linked_records as u32,
    })
}

/// The root row a record of scope `path` belongs to, following each parent
/// link without a `deleted` filter so a deleted line still finds its invoice.
async fn root_of<'s>(
    tx: &mut Transaction<'_, Postgres>,
    scopes: &'s BTreeMap<String, Scope>,
    links: &BTreeMap<String, CollectionRoute>,
    mut path: &'s str,
    mut record: i64,
) -> Result<Option<i64>> {
    while !path.is_empty() {
        if links[path].via.is_some() {
            return Ok(None);
        }
        let scope = &scopes[path];
        let qualified = load(&mut **tx, scope.table).await?.read_sql();
        let parent: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {qualified} WHERE id = $1",
            quote(&links[path].link)
        )))
        .bind(record)
        .fetch_optional(&mut **tx)
        .await?;
        let Some(parent) = parent.flatten() else {
            return Ok(None);
        };
        record = parent;
        path = &scope.parent;
    }
    Ok(Some(record))
}

fn relative_path<'a>(path: &'a str, scope: &str) -> Result<&'a str> {
    if scope.is_empty() {
        return Ok(path);
    }
    path.strip_prefix(scope).and_then(|tail| tail.strip_prefix('.'))
        .ok_or_else(|| anyhow::anyhow!("Binding has no field path"))
}

async fn inferred_scope_table(
    tx: &mut sqlx::PgConnection,
    child: i64,
    root: i64,
) -> Result<i64> {
    if let Some((parent, _)) = row_locks::owner_link(tx, child).await? {
        return Ok(parent);
    }
    let parents = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT parent.id FROM table_definition_links link
         JOIN table_definitions parent ON parent.id = link.linked_table_id
         WHERE link.source_table_id = $1 AND parent.root_table_definition_id = $2
           AND parent.deleted = FALSE AND parent.id <> $1",
    )
    .bind(child)
    .bind(root)
    .fetch_all(&mut *tx)
    .await?;
    ensure!(parents.len() == 1, "Collection has no unique parent table");
    Ok(parents[0])
}

async fn source_record(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: i64,
    sources: &mut DocumentSources,
    row_version: Option<i64>,
    via: Option<SourcePath>,
) -> Result<u32> {
    let key = SourceIdentity {
        table, record, row_version,
        via: via.as_ref().map(|path| (path.origin_index, path.links.iter().map(|link| link.column_id).collect())),
    };
    if let Some(&index) = sources.seen.get(&key) {
        return Ok(index);
    }
    if sources.records.len() >= repo::MAX_SOURCE_RECORDS {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-6b84561c0fdc").into());
    }
    let crate::catalog::repo::tables::QualifiedName {
        schema_name: profile_name,
        table_name,
    } = crate::catalog::repo::tables::qualified_name_by_id(&mut **tx, table)
        .await
        .and_then(crate::catalog::repo::required)?;
    let index = sources.records.len() as u32;
    sources.seen.insert(key, index);
    sources.records.push(SourceRecord {
        profile_name,
        table_name,
        table_def_id: table,
        record_id: record,
        row_version,
        via,
        collection_link_column_id: None,
    });
    Ok(index)
}

enum ReadVersion {
    Live,
    FrozenCurrent(i64),
    Saved(i64),
}

async fn read_row(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: i64,
    columns: &[TableColumnMapping],
    version: Option<i64>,
) -> Result<(PgRow, ReadVersion)> {
    let source = load(&mut **tx, table).await?;
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut **tx, table, columns).await?;
    let items = crate::column_types::row_currency::currency_select_items(columns, "current_row.", &sources)?;
    let currencies = items.into_iter().map(|item| format!(", {item}")).collect::<String>();
    let frozen = version.filter(|_| source.history() == HistoryPolicy::ManagedVersions);
    let held = link_paths::suspension_sql(source.schema_id, table, "current_row.id");
    let row = if let Some(version) = frozen {
        // Use the record reader's frozen projection even while this version is
        // still current. Hold it stable until the draft registers its reads.
        let at_version = link_paths::join_at_version(&source, table, "live", "$2::bigint", "current_row");
        let relation = source.physical_relation();
        let scope = source.scope_predicate();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT current_row.*{currencies}, current_row_saved_version.version_number AS __saved_version,
                    CASE WHEN current_row_saved_version.id IS NULL THEN {held} -> '$links'
                         ELSE current_row_saved_version.snapshot -> '$suspended_lookups' -> '$links' END AS __lookup_versions
             FROM (SELECT * FROM {relation} WHERE id = $1 AND {scope} FOR SHARE) live {at_version}
             WHERE current_row.id IS NOT NULL AND (live.deleted = FALSE OR current_row_saved_version.id IS NOT NULL)"
        ))).bind(record).bind(version).fetch_optional(&mut **tx).await?
    } else {
        let qualified = source.read_sql();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT current_row.*{currencies}, {held} -> '$links' AS __lookup_versions
             FROM {qualified} current_row WHERE id = $1 AND deleted = FALSE
               AND ($2::bigint IS NULL OR current_row.version = $2)"
        ))).bind(record).bind(version).fetch_optional(&mut **tx).await?
    }
    .ok_or_else(|| crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-document-record-missing",
        &[("record", record.to_string()), ("table", table.to_string())],
    ))?;
    let read = match frozen {
        None => ReadVersion::Live,
        Some(version) => match row.try_get::<Option<i64>, _>("__saved_version")? {
            Some(saved) => ReadVersion::Saved(saved),
            None => ReadVersion::FrozenCurrent(version),
        },
    };
    Ok((row, read))
}

fn cell(
    row: &PgRow,
    column: &TableColumnMapping,
    money: MoneyOutput,
    position: Option<&crate::tables_data::operations::link_positions::LinkPosition>,
) -> Result<Value> {
    let name = column.physical_name.as_str();
    use crate::catalog::shared::cell::Cell;
    let include_currency = column.field_type.is_money() && matches!(money, MoneyOutput::WithCurrency);
    if let Some(captured) = position.and_then(|p| p.cells.get(name)) {
        return document_value(captured.read(column)?, include_currency);
    }
    let currency = crate::column_types::row_currency::currency_on_row(
        row, &column.field_type, column.currency.as_deref(), &column.row_currency,
    )?;
    document_value(Cell::read(row, name, &column.field_type, currency.as_deref())?, include_currency)
}

// Convert to the template contract once, after resolving any historical pin.
fn document_value(value: crate::catalog::shared::cell::Cell, include_currency: bool) -> Result<Value> {
    use crate::catalog::shared::cell::Cell;
    match (include_currency, value) {
        (true, Cell::Empty) => Ok(Value::Null),
        (true, Cell::Money(amount)) => Ok(common::iso_money::serde::to_value(&amount)),
        (true, _) => anyhow::bail!("Expected a money cell for the document binding"),
        (false, value) => Ok(Value::String(value.to_string())),
    }
}

fn set_path(target: &mut Value, path: &str, value: Value) -> Result<()> {
    let mut target = target;
    let parts = common::typst_contract::path_segments(path)?;
    for part in &parts[..parts.len() - 1] {
        target = target.as_object_mut().ok_or_else(|| anyhow::anyhow!("Conflicting binding paths"))?
            .entry(part.as_str()).or_insert_with(|| json!({}));
    }
    target.as_object_mut().ok_or_else(|| anyhow::anyhow!("Conflicting binding paths"))?
        .insert(parts[parts.len() - 1].to_owned(), value);
    Ok(())
}

fn hydrate<'a>(
    tx: &'a mut Transaction<'_, Postgres>,
    path: &'a str,
    record: i64,
    plan: &'a DocumentPlan,
    sources: &'a mut DocumentSources,
) -> Pin<Box<dyn Future<Output = Result<Value>> + Send + 'a>> {
    Box::pin(async move {
        let DocumentPlan { scopes, links, bindings, money } = plan;
        let scope = &scopes[path];
        let columns = load_table_column_mappings(&mut **tx, scope.table, &[]).await?;
        let (row, _) = read_row(tx, scope.table, record, &columns, None).await?;
        let origin_index = source_record(tx, scope.table, record, sources, None, None).await?;
        let mut data = json!({});
        'fields: for binding in bindings.iter().filter(|binding| binding.scope == path) {
            let bound = columns.iter().find(|column| column.id == binding.column)
                .ok_or_else(|| anyhow::anyhow!("Bound document column is missing"))?;
            let mut column = if let Some((link, _)) = &binding.lookup {
                columns.iter().find(|column| column.id == *link)
                    .ok_or_else(|| anyhow::anyhow!("Document LOOKUP link is missing"))?
            } else {
                bound
            };
            let mut table = scope.table;
            let mut current = record;
            let mut linked_row = None;
            let mut parent_frozen = false;
            let mut route = Vec::new();
            let mut position: Option<crate::tables_data::operations::link_positions::LinkPosition> = None;
            let mut linked_columns;
            for source in binding.sources() {
                ensure!(matches!(column.field_type, FieldType::Link(_)), "Source binding must use a link");
                route.push(SourceLink { column_id: column.id, column_name: column.display_name.clone() });
                let input = linked_row.as_ref().unwrap_or(&row);
                let held: Option<Value> = input.try_get("__lookup_versions")?;
                let key = source.version_column.as_str();
                let frozen = held.and_then(|values| values[key].as_i64());
                // The path belongs to the first frozen edge. An intermediate
                // live row may have moved on, or still store a much older
                // generation from when its LOOKUP was initially selected.
                position = if let Some(mut parent) = position {
                    parent.links.remove(key)
                } else if !parent_frozen && (source.copied || frozen.is_some()) {
                    crate::tables_data::operations::link_positions::referenced_position(
                        tx, table, current, 0, key,
                    ).await?
                } else { None };
                let linked = match &position {
                    Some(pin) => {
                        ensure!(pin.table == source.target.table, "Document link target changed");
                        Some(pin.id)
                    }
                    None => input.try_get::<Option<i64>, _>(column.physical_name.as_str())?,
                };
                let Some(id) = linked else {
                    if required_columns(tx, table).await?.contains(&column.physical_name) {
                        return Err(crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-document-link-required",
                            &[("column", column.display_name.clone()), ("record", current.to_string())],
                        ).into());
                    }
                    let value = if binding.lookup.is_some() {
                        cell(&row, bound, *money, None)?
                    } else {
                        Value::String(String::new())
                    };
                    set_path(&mut data, &binding.relative, value)?;
                    continue 'fields;
                };
                let version = match position.as_ref().map(|pin| pin.version).or(frozen) {
                    Some(version) => Some(version),
                    None if source.copied || parent_frozen => Some(input.try_get::<i64, _>(source.version_column.as_str())?),
                    None => None,
                };
                table = source.target.table;
                current = id;
                linked_columns = load_table_column_mappings(&mut **tx, table, &[]).await?;
                let (resolved, read) = read_row(tx, table, current, &linked_columns, version).await?;
                linked_row = Some(resolved);
                let saved = match read {
                    ReadVersion::Saved(version) => Some(version),
                    ReadVersion::FrozenCurrent(version) if parent_frozen => {
                        sources.copied.insert((table, current, version));
                        None
                    }
                    _ => None,
                };
                parent_frozen = version.is_some();
                let via = if let Some(pin) = position.as_ref().filter(|pin| has_pinned_values(pin)) {
                    use sha2::{Digest, Sha256};
                    // Identical balances may be different movements. Bind the reviewed
                    // path to those movements without bypassing ledger read permissions.
                    let movement_digest = if pin.ledger_entry_ids.is_empty() {
                        Vec::new()
                    } else {
                        Sha256::digest(serde_json::to_vec(&pin.ledger_entry_ids)?).to_vec()
                    };
                    Some(SourcePath {
                        origin_index, links: route.clone(), position_version: pin.version, movement_digest,
                    })
                } else {
                    None
                };
                source_record(tx, table, current, sources, saved, via).await?;
                column = linked_columns.iter().find(|column| column.id == source.target.column)
                    .ok_or_else(|| anyhow::anyhow!("Linked document column is missing"))?;
            }
            let value = if binding.lookup.is_some() {
                // The record reader already resolved the LOOKUP, including a suspended
                // NULL or historical value. Keep the same value that the user reviewed.
                cell(&row, bound, *money, None)?
            } else {
                cell(linked_row.as_ref().unwrap_or(&row), column, *money, position.as_ref())?
            };
            set_path(&mut data, &binding.relative, value)?;
        }
        for (child_path, child) in scopes.iter().filter(|(key, child)| !key.is_empty() && child.parent == path) {
            let route = &links[child_path];
            let key = if let Some(via) = &route.via {
                let Some(id) = row.try_get::<Option<i64>, _>(via.link.as_str())? else {
                    set_path(&mut data, &child.key, json!([]))?;
                    continue;
                };
                read_row(tx, via.table, id, &[], None).await?;
                let index = source_record(tx, via.table, id, sources, None, None).await?;
                sources.records[index as usize].collection_link_column_id = Some(via.column);
                id
            } else {
                record
            };
            let qualified = load(&mut **tx, child.table).await?.read_sql();
            let records: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {qualified} WHERE {} = $1 AND deleted = FALSE ORDER BY id LIMIT $2",
                quote(&route.link)
            )))
            .bind(key)
            .bind((repo::MAX_COLLECTION_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?;
            repo::validate_collection_size(child_path, records.len())?;
            let mut items = Vec::new();
            for record in records {
                items.push(
                    hydrate(tx, child_path, record, plan, sources).await?,
                );
            }
            set_path(&mut data, &child.key, Value::Array(items))?;
        }
        Ok(data)
    })
}

fn has_pinned_values(position: &crate::tables_data::operations::link_positions::LinkPosition) -> bool {
    !position.ledger_entry_ids.is_empty() || !position.cells.is_empty()
        || position.links.values().any(has_pinned_values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::documents::{DocumentFormat, DocumentTemplateVersionRow};

    #[test]
    fn collection_limit_rejects_overflow_without_truncating() {
        repo::validate_collection_size("items[]", 500).unwrap();
        let error = repo::validate_collection_size("items[]", 501).unwrap_err();
        assert_eq!(repo::status(error).code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn nested_collections_keep_object_prefixes_relative_to_each_parent() {
        let path = "invoice.lines[].details.taxes[].rate";
        let scopes = common::typst_contract::collection_paths(path).unwrap();
        let lines = Scope::collection(2, &scopes[0], String::new()).unwrap();
        let taxes = Scope::collection(3, &scopes[1], scopes[0].clone()).unwrap();
        let mut line = json!({});
        set_path(&mut line, &taxes.key, json!([{"rate": "23"}])).unwrap();
        let mut data = json!({});
        set_path(&mut data, &lines.key, json!([line])).unwrap();
        assert_eq!(relative_path(path, &scopes[1]).unwrap(), "rate");
        let source = "{{#invoice.lines}}{{#details.taxes}}{{rate}}{{/details.taxes}}{{/invoice.lines}}";
        assert_eq!(common::text_template::render(source, &data).unwrap(), "23");
    }

    #[test]
    fn generated_invoice_validates_dotted_fields_in_header_and_items() {
        let template = DocumentTemplateVersionRow {
            id: 1,
            template_id: 1,
            template_name: "Invoice".into(),
            input_table_name: "invoices".into(),
            format: DocumentFormat::PlainText,
            version: 1,
            source_code: concat!(
                r#"{{ Zakazka."C.Faktury" }} {{ Zakazka.C.Faktury }} {{ adresar.tel. }} "#,
                r#"{{ #items }}{{ Tovar.DPH % }} {{ Tovar."ref." }}{{ /items }}"#
            ).into(),
            source_sha256: String::new(),
            renderer_version: common::text_template::VERSION.into(),
            pdf_layout: None,
            created_by: None,
            created_at: jiff::Timestamp::UNIX_EPOCH,
        };
        let mut data = json!({});
        set_path(&mut data, r#"Zakazka."C.Faktury""#, json!("1508")).unwrap();
        set_path(&mut data, "Zakazka.C.Faktury", json!("nested")).unwrap();
        assert_eq!(data["Zakazka"], json!({"C.Faktury": "1508", "C": {"Faktury": "nested"}}));
        set_path(&mut data, "adresar.tel.", json!("+421 900")).unwrap();
        let mut item = json!({});
        set_path(&mut item, "Tovar.DPH %", json!("23")).unwrap();
        set_path(&mut item, r#"Tovar."ref.""#, json!("A1")).unwrap();
        data["items"] = json!([item, item]);
        repo::validate_data(&template, &data).unwrap();

        data["items"][1]["Tovar"] = json!({"DPH %": "23", "ref": "A2"});
        let error = repo::status(repo::validate_data(&template, &data).unwrap_err());
        assert_eq!(error.metadata().get("kompress-message-key").unwrap(), "server-template-ac771a1d80f8");
    }
}
