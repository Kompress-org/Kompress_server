use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;

use anyhow::{Result, bail, ensure};
use common::field_type::FieldType;
use common::proto::kompress::document_data::{
    PrepareDocumentRequest, PrepareDocumentResponse, SourceRecord,
};
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction, TypeInfo, ValueRef, postgres::PgRow};
use tonic::Status;

use crate::capabilities::contracts::RowContext;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::table_source::{load, quote};
use crate::column_types::column_text::column_text;
use crate::column_types::temporal::InstantText;

use super::{DocumentDataChangeKind, repo, templates};

struct Binding {
    scope: String,
    relative: String,
    column: i64,
    source: Vec<repo::SourceColumn>,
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
        let mut roots = Vec::new();
        if table == root {
            roots.push(record);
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
                roots.push(root_record);
            }
            let left = context
                .previous
                .and_then(|row| row.get(&links[path]))
                .and_then(|cell| match cell {
                    Cell::Link { id, .. } | Cell::Integer(id) => Some(*id),
                    _ => None,
                });
            if let Some(parent) = left
                && let Some(root_record) =
                    root_of(tx, scopes, links, &scope.parent, parent).await?
                && !roots.contains(&root_record)
            {
                roots.push(root_record);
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
            let previous = if let Some(run) = run {
                let head = repo::snapshot_on(tx, &profile, run, repo::SnapshotSelection::Working)
                    .await?.ok_or_else(|| anyhow::anyhow!("Document snapshot is missing"))?;
                if repo::is_archived(tx, &profile, &head).await? {
                    continue;
                }
                Some(head)
            } else {
                None
            };
            let (source_data, sources) = prepare_data(tx, &plan, root_record).await?;
            let mut adjusted = None;
            if let Some(head) = &previous
                && head.template_version_id == template_id && head.source_records == sources
            {
                let baseline = head.source_data.as_ref().unwrap_or(&head.data);
                if *baseline == source_data {
                    continue;
                }
                if head.source_data.is_some() {
                    let mut merged = source_data.clone();
                    retain_adjustments(baseline, &head.data, &mut merged);
                    adjusted = Some(merged);
                }
            }
            let data = adjusted.as_ref().unwrap_or(&source_data);
            let template = templates::get_on(&mut **tx, template_id).await?
                .ok_or_else(|| anyhow::anyhow!("Document template is missing"))?;
            repo::validate_data(&template, data)?;
            let (run, version) = match previous {
                Some(snapshot) => (
                    snapshot.document_run_id,
                    repo::next_draft_revision(tx, &profile, &snapshot).await?,
                ),
                None => {
                    let run = sqlx::query_scalar!(
                        "INSERT INTO doc_runs (created_by, schema_id) VALUES ($1, $2) RETURNING id",
                        context.actor_id,
                        profile.schema_id,
                    ).fetch_one(&mut **tx).await?;
                    (run, 1)
                }
            };
            repo::insert_snapshot(
                tx,
                &profile,
                run,
                version,
                template_id,
                &sources,
                data,
                &source_data,
                DocumentDataChangeKind::Generated,
                context.actor_id,
            )
            .await?;
        }
    }
    Ok(())
}

// Only merge a matching template and the same ordered set of source rows.
// The record wins when both editors have changed the same field.
fn retain_adjustments(before: &Value, edited: &Value, after: &mut Value) {
    if before == edited {
        return;
    }
    if *before == *after {
        after.clone_from(edited);
        return;
    }
    match (before, edited, after) {
        (Value::Object(old), Value::Object(draft), Value::Object(new)) => {
            for (key, value) in new {
                if let (Some(original), Some(adjustment)) = (old.get(key), draft.get(key)) {
                    retain_adjustments(original, adjustment, value);
                }
            }
        }
        (Value::Array(old), Value::Array(draft), Value::Array(new))
            if old.len() == draft.len() && old.len() == new.len() =>
        {
            for ((original, adjustment), value) in old.iter().zip(draft).zip(new) {
                retain_adjustments(original, adjustment, value);
            }
        }
        _ => {}
    }
}

#[derive(Clone, Copy)]
enum MoneyOutput {
    Text,
    WithCurrency,
}

struct DocumentPlan {
    money: MoneyOutput,
    scopes: BTreeMap<String, Scope>,
    links: BTreeMap<String, String>,
    bindings: Vec<Binding>,
}

async fn load_plan(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    template_id: i64,
    root: i64,
    money: MoneyOutput,
) -> Result<DocumentPlan> {
    let rows = sqlx::query!(
        r#"SELECT b.field_path, b.table_definition_id, b.column_definition_id,
                  b.source_table_definition_id, b.source_column_definition_id, link.linked_table_id AS "linked_table_id?"
           FROM doc_bindings b
           LEFT JOIN table_definition_links link ON link.source_table_id = b.table_definition_id AND link.column_id = b.column_definition_id
           WHERE b.schema_id = $1 AND b.template_version_id = $2 ORDER BY b.ordinal"#,
        schema_id,
        template_id,
    )
    .fetch_all(&mut **tx)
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
                if row.linked_table_id != Some(table) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition, "server-template-c84faf41eb59",
                        &[("v0", path)],
                    ).into());
                }
                repo::linked_path(tx, schema_id, &path, repo::SourceColumn { table, column }).await?
            }
            (None, None) => Vec::new(),
            _ => bail!("Incomplete linked document binding"),
        };
        bindings.push(Binding {
            scope,
            relative,
            column: row.column_definition_id,
            source,
        });
    }
    // A collection containing only subcollections has no binding of its own.
    let mut missing = scopes.values()
        .filter(|scope| !scopes.contains_key(&scope.parent))
        .map(|scope| (scope.table, scope.parent.clone()))
        .collect::<Vec<_>>();
    while let Some((child, path)) = missing.pop() {
        if scopes.contains_key(&path) {
            continue;
        }
        let table = parent_table(tx, child, root).await?;
        let parent = common::typst_contract::collection_paths(&path)?
            .into_iter().rev().nth(1).unwrap_or_default();
        if !scopes.contains_key(&parent) {
            missing.push((table, parent.clone()));
        }
        scopes.insert(path.clone(), Scope::collection(table, &path, parent)?);
    }
    let mut links = BTreeMap::new();
    for (path, scope) in &scopes {
        if path.is_empty() {
            continue;
        }
        let parent = scopes.get(&scope.parent)
            .ok_or_else(|| anyhow::anyhow!("Missing parent binding scope"))?;
        links.insert(path.clone(), parent_link(tx, scope.table, parent.table).await?);
    }
    Ok(DocumentPlan { money, scopes, links, bindings })
}

async fn prepare_data(
    tx: &mut Transaction<'_, Postgres>,
    plan: &DocumentPlan,
    record: i64,
) -> Result<(Value, Vec<SourceRecord>)> {
    let mut sources = Vec::new();
    let mut seen = HashSet::new();
    let data = hydrate(tx, "", record, plan, &mut sources, &mut seen).await?;
    repo::validate_source_limits(&sources)?;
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
    let linked: HashSet<_> = plan.bindings.iter()
        .flat_map(|binding| binding.source.iter().map(|source| source.table))
        .collect();
    for &table in tables.union(&linked) {
        if table != root {
            crate::auth::rbac::authorize_catalogue_read_on(&mut tx, role, table).await?;
        }
    }
    let template = templates::get_on(&mut tx, version).await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-138a80aa6486"))?;
    repo::ensure_format(&profile, &template)?;
    let (data, source_records) = prepare_data(&mut tx, &plan, request.record_id).await?;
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
    links: &BTreeMap<String, String>,
    mut path: &'s str,
    mut record: i64,
) -> Result<Option<i64>> {
    while !path.is_empty() {
        let scope = &scopes[path];
        let qualified = load(&mut **tx, scope.table).await?.read_sql();
        let parent: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {qualified} WHERE id = $1",
            quote(&links[path])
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

async fn parent_table(
    tx: &mut Transaction<'_, Postgres>,
    child: i64,
    root: i64,
) -> Result<i64> {
    let parents = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT parent.id FROM table_definition_links link
         JOIN table_definitions parent ON parent.id = link.linked_table_id
         WHERE link.source_table_id = $1 AND parent.root_table_definition_id = $2
           AND parent.deleted = FALSE AND parent.id <> $1",
    )
    .bind(child)
    .bind(root)
    .fetch_all(&mut **tx)
    .await?;
    ensure!(parents.len() == 1, "Collection has no unique parent table");
    Ok(parents[0])
}

async fn parent_link(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    parent: i64,
) -> Result<String> {
    let ids: Vec<i64> = sqlx::query_scalar!(
        "SELECT column_id FROM table_definition_links WHERE source_table_id = $1 AND linked_table_id = $2",
        table,
        parent,
    ).fetch_all(&mut **tx).await?;
    let columns = load_table_column_mappings(&mut **tx, table, &[]).await?;
    let matches: Vec<_> = columns.iter()
        .filter(|column| ids.contains(&column.id) && matches!(column.field_type, FieldType::Link(_)))
        .collect();
    if matches.len() == 1 {
        return Ok(matches[0].physical_name.clone());
    }
    let required = required_columns(tx, table).await?;
    let preferred: Vec<_> = matches.iter()
        .filter(|column| required.contains(&column.physical_name))
        .collect();
    ensure!(preferred.len() == 1, "Collection has no unique required parent link");
    Ok(preferred[0].physical_name.clone())
}

async fn required_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
) -> Result<HashSet<String>> {
    let rules = sqlx::query!(
        "SELECT data_key, config FROM table_validation_rules WHERE table_def_id = $1",
        table,
    )
    .fetch_all(&mut **tx)
    .await?;
    let mut required = HashSet::new();
    for rule in rules {
        let validation = crate::table_validation::config::deserialize_field_validation(rule.data_key, rule.config)?;
        if validation.required {
            required.insert(validation.data_key);
        }
    }
    Ok(required)
}

async fn source_record(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: i64,
    sources: &mut Vec<SourceRecord>,
    seen: &mut HashSet<(i64, i64)>,
) -> Result<()> {
    if seen.insert((table, record)) {
        if sources.len() >= repo::MAX_SOURCE_RECORDS {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-6b84561c0fdc").into());
        }
        let crate::catalog::repo::tables::QualifiedName {
            schema_name: profile_name,
            table_name,
        } = crate::catalog::repo::tables::qualified_name_by_id(&mut **tx, table)
            .await
            .and_then(crate::catalog::repo::required)?;
        sources.push(SourceRecord {
            profile_name,
            table_name,
            table_def_id: table,
            record_id: record,
        });
    }
    Ok(())
}

async fn read_row(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    record: i64,
    columns: &[TableColumnMapping],
) -> Result<PgRow> {
    let qualified = load(&mut **tx, table).await?.read_sql();
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut **tx, table, columns).await?;
    let items = crate::column_types::row_currency::currency_select_items(columns, "current_row.", &sources)?;
    let currencies = items.into_iter().map(|item| format!(", {item}")).collect::<String>();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT current_row.*{currencies} FROM {qualified} current_row WHERE id = $1 AND deleted = FALSE"
    )))
    .bind(record)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-document-record-missing",
        &[("record", record.to_string()), ("table", table.to_string())],
    ).into())
}

fn cell(row: &PgRow, column: &TableColumnMapping, money: MoneyOutput) -> Result<Value> {
    let name = column.physical_name.as_str();
    let raw = row.try_get_raw(name)?;
    let include_currency = column.field_type.is_money() && matches!(money, MoneyOutput::WithCurrency);
    if raw.is_null() {
        return Ok(if include_currency { Value::Null } else { Value::String(String::new()) });
    }
    let currency = crate::column_types::row_currency::currency_on_row(row, &column.field_type, column.currency.as_deref(), &column.row_currency)?;
    let text = match raw.type_info().name() {
        "INT8" => row.try_get::<i64, _>(name)?.to_string(),
        "INT4" => row.try_get::<i32, _>(name)?.to_string(),
        "BOOL" => row.try_get::<bool, _>(name)?.to_string(),
        _ => column_text(
            row,
            name,
            &column.display_name,
            Some(&column.field_type),
            currency.as_deref(),
            InstantText::Canonical,
        )?,
    };
    if include_currency {
        return Ok(json!({ "amount": text, "currency": currency }));
    }
    Ok(Value::String(text))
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
    sources: &'a mut Vec<SourceRecord>,
    seen: &'a mut HashSet<(i64, i64)>,
) -> Pin<Box<dyn Future<Output = Result<Value>> + Send + 'a>> {
    Box::pin(async move {
        let DocumentPlan { scopes, links, bindings, money } = plan;
        let scope = &scopes[path];
        let columns = load_table_column_mappings(&mut **tx, scope.table, &[]).await?;
        let row = read_row(tx, scope.table, record, &columns).await?;
        source_record(tx, scope.table, record, sources, seen).await?;
        let mut data = json!({});
        'fields: for binding in bindings.iter().filter(|binding| binding.scope == path) {
            let mut column = columns.iter().find(|column| column.id == binding.column)
                .ok_or_else(|| anyhow::anyhow!("Bound document column is missing"))?;
            let mut table = scope.table;
            let mut current = record;
            let mut linked_row = None;
            let mut linked_columns;
            for source in &binding.source {
                ensure!(matches!(column.field_type, FieldType::Link(_)), "Source binding must use a link");
                let linked: Option<i64> = linked_row.as_ref().unwrap_or(&row).try_get(column.physical_name.as_str())?;
                let Some(id) = linked else {
                    if required_columns(tx, table).await?.contains(&column.physical_name) {
                        return Err(crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-document-link-required",
                            &[("column", column.display_name.clone()), ("record", current.to_string())],
                        ).into());
                    }
                    set_path(&mut data, &binding.relative, Value::String(String::new()))?;
                    continue 'fields;
                };
                table = source.table;
                current = id;
                linked_columns = load_table_column_mappings(&mut **tx, table, &[]).await?;
                linked_row = Some(read_row(tx, table, current, &linked_columns).await?);
                source_record(tx, table, current, sources, seen).await?;
                column = linked_columns.iter().find(|column| column.id == source.column)
                    .ok_or_else(|| anyhow::anyhow!("Linked document column is missing"))?;
            }
            let value = cell(linked_row.as_ref().unwrap_or(&row), column, *money)?;
            set_path(&mut data, &binding.relative, value)?;
        }
        for (child_path, child) in scopes.iter().filter(|(key, child)| !key.is_empty() && child.parent == path) {
            let qualified = load(&mut **tx, child.table).await?.read_sql();
            let records: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {qualified} WHERE {} = $1 AND deleted = FALSE ORDER BY id LIMIT $2",
                quote(&links[child_path])
            )))
            .bind(record)
            .bind((repo::MAX_COLLECTION_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?;
            repo::validate_collection_size(child_path, records.len())?;
            let mut items = Vec::new();
            for record in records {
                items.push(
                    hydrate(tx, child_path, record, plan, sources, seen).await?,
                );
            }
            set_path(&mut data, &child.key, Value::Array(items))?;
        }
        Ok(data)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::documents::{DocumentFormat, DocumentTemplateVersionRow};

    #[test]
    fn source_changes_preserve_unrelated_manual_draft_edits() {
        let before = json!({"number": "1", "lines": [{"quantity": "3", "label": "Item"}]});
        let edited = json!({"number": "custom", "lines": [{"quantity": "5", "label": "Edited"}]});
        let mut after = json!({"number": "1", "lines": [{"quantity": "4", "label": "Item"}]});
        retain_adjustments(&before, &edited, &mut after);
        assert_eq!(after, json!({"number": "custom", "lines": [{"quantity": "4", "label": "Edited"}]}));
    }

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
