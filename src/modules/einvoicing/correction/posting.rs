//! An outbound 384 describes an existing invoice. Its source rows must not
//! create accounting movements, even when automatic posting is configured on
//! the invoice lines rather than the header.

use common::proto::kompress::document_data::SourceRecord;
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::{CBC, INVOICE, Node};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source::{self, quote};
use crate::i18n;
use crate::modules::xml::{
    self,
    service::{Mapping, Template},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Treatment {
    Ordinary,
    Correction,
}

pub(crate) const POSTING_MODULES: [&str; 3] = [crate::modules::einvoicing::ID, xml::ID, "accounting"];

// An XML repeat can use a plain link without the table's owner lifecycle.
// The insert reads the type and the header edit reads the lines, so both
// must participate in serializable conflict detection.
pub(crate) async fn inserts_invoice_lines(
    connection: &mut PgConnection,
    table_ids: &[i64],
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM xml_mapping_nodes n
             JOIN xml_mappings m ON m.id = n.mapping_id
             JOIN einvoicing_channels c ON c.mapping_id = m.id AND c.schema_id = m.schema_id
             JOIN table_accounting_definitions a ON a.table_definition_id = n.repeat_table_id AND a.schema_id = m.schema_id
             WHERE n.repeat_table_id = ANY($1) AND n.direction <> 'import'
               AND (m.root_element = 'Invoice' OR m.root_element LIKE '%:Invoice')
         )",
    )
    .bind(table_ids)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

fn conflict() -> Status {
    i18n::status(
        Code::FailedPrecondition,
        "server-correction-mapping-conflict",
    )
}

// Compile just the type code. This uses exactly the exporter's handling of
// defaults and linked values without reading the whole invoice on each line.
fn type_template(mut mapping: Mapping, template: &Template) -> Result<Option<Template>, Status> {
    let mut codes = template.root.children.iter().filter(|element| {
        element.matches(Some(CBC), "InvoiceTypeCode") && element.text.export.is_some()
    });
    let Some(code) = codes.next() else {
        return Ok(None);
    };
    if code.repeat.is_some() || codes.next().is_some() {
        return Err(conflict());
    }
    mapping.nodes.retain(|node| {
        node.path.attribute.is_none()
            && matches!(node.path.elements.as_slice(), [step] if step.name == code.name)
    });
    Template::compile(&mapping).map(Some)
}

// Follow only the declared physical owner links. In particular a linked
// party or product shared by several invoices is never a correction row.
async fn owner(
    connection: &mut PgConnection,
    template: &Template,
    mut scope: usize,
    mut record: i64,
) -> Result<Option<i64>, Status> {
    if scope == 0 {
        return Ok(Some(record));
    }
    while let Some(parent) = template.scopes[scope].parent {
        let child = &template.scopes[scope];
        let route = child.route.as_ref().ok_or_else(conflict)?;
        if route.via.is_some() {
            return Ok(None);
        }
        let link = quote(&route.link);
        let source = table_source::load(&mut *connection, child.table_id).await?;
        let sql = format!(
            "SELECT {link} FROM {} WHERE id = $1 AND ({}) FOR SHARE",
            source.physical_relation(),
            source.scope_predicate(),
        );
        let id: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(record)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let Some(id) = id else { return Ok(None) };
        record = id;
        scope = parent;
    }
    // Serialize a child posting with a concurrent change of the header type.
    let header = table_source::load(&mut *connection, template.scopes[0].table_id).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND ({}) FOR SHARE",
        header.physical_relation(),
        header.scope_predicate(),
    )))
    .bind(record)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(Some(record))
}

async fn posted(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    records: &[i64],
) -> Result<bool, Status> {
    if records.is_empty() {
        return Ok(false);
    }
    // A reversal preserves the original movement and its source identity.
    // Reusing that identity for a correction would rewrite its meaning.
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM journal_lines WHERE schema_id = $1
             AND source_table_definition_id = $2 AND source_record_id = ANY($3))",
    )
    .bind(schema_id)
    .bind(table_id)
    .bind(records)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

#[derive(Clone, Copy)]
enum TreeCheck {
    Posted,
    AutomaticChildren,
}

async fn tree_matches(
    connection: &mut PgConnection,
    schema_id: i64,
    template: &Template,
    start: usize,
    record_id: i64,
    check: TreeCheck,
) -> Result<bool, Status> {
    let mut records = vec![vec![]; template.scopes.len()];
    records[start].push(record_id);
    for (index, scope) in template.scopes.iter().enumerate().skip(start) {
        if !scope.direction.exports() {
            continue;
        }
        if index != start {
            let parent = scope.parent.ok_or_else(conflict)?;
            if records[parent].is_empty() {
                continue;
            }
            let source = table_source::load(&mut *connection, scope.table_id).await?;
            let route = scope.route.as_ref().ok_or_else(conflict)?;
            if route.via.is_some() {
                continue;
            }
            let link = quote(&route.link);
            let live = if source
                .storage
                .as_ref()
                .is_none_or(|s| s.deletion.is_soft_delete())
            {
                "NOT deleted"
            } else {
                "TRUE"
            };
            let sql = format!(
                "SELECT id FROM {} WHERE {link} = ANY($1) AND {live} AND ({})",
                source.physical_relation(),
                source.scope_predicate(),
            );
            records[index] = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                .bind(&records[parent])
                .fetch_all(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
        }
        let found = match check {
            TreeCheck::Posted => posted(connection, schema_id, scope.table_id, &records[index]).await?,
            TreeCheck::AutomaticChildren if index != start && !records[index].is_empty() => {
                crate::modules::accounting::accounting_columns(connection, scope.table_id)
                    .await?
                    .is_some()
            }
            TreeCheck::AutomaticChildren => false,
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

// Do not turn the source of a finalized or potentially delivered correction
// into an ordinary journal by changing its type or remapping its column.
async fn issued_correction(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    record_id: i64,
) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM doc_draft_cycles
                        WHERE schema_id = $1 AND invoice_correction IS NOT NULL
                          AND finalized_at IS NOT NULL AND discarded_at IS NULL
                          AND (issued_sources->0->>'table_def_id')::BIGINT = $2
                          AND (issued_sources->0->>'record_id')::BIGINT = $3)
             OR EXISTS (SELECT 1 FROM einvoicing_deliveries
                        WHERE schema_id = $1 AND source_table_id = $2 AND record_id = $3
                          AND document_run_id IS NULL AND corrects_xml_sha256 IS NOT NULL AND NOT retried
                          AND status IN ('pending', 'accepted', 'failed', 'unconfirmed'))",
    )
    .bind(schema_id)
    .bind(table_id)
    .bind(record_id)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)
}

/// Called by accounting after a row write, before it creates or replaces a
/// journal. A header can own posted lines even if it has no posting rule.
pub(crate) async fn nonfinancial(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
    record_id: i64,
    previous: Option<&PhysicalRow<Cell>>,
) -> Result<bool, Status> {
    let enabled: bool = sqlx::query_scalar(
        "SELECT to_regclass('einvoicing_channels') IS NOT NULL
            AND EXISTS (SELECT 1 FROM schemas s JOIN profile_modules p ON p.scope_name = s.name
                        WHERE s.id = $1 AND p.module_id = $2)
            AND EXISTS (SELECT 1 FROM schemas s JOIN profile_modules p ON p.scope_name = s.name
                        WHERE s.id = $1 AND p.module_id = $3)",
    )
    .bind(schema_id)
    .bind(crate::modules::einvoicing::ID)
    .bind(xml::ID)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if !enabled {
        return Ok(false);
    }
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT m.name FROM einvoicing_channels c
         JOIN xml_mappings m ON m.id = c.mapping_id AND m.schema_id = c.schema_id
         WHERE c.schema_id = $1 AND (m.root_element = 'Invoice' OR m.root_element LIKE '%:Invoice')
           AND (m.table_id = $2 OR EXISTS (SELECT 1 FROM xml_mapping_nodes n
                WHERE n.mapping_id = m.id AND n.repeat_table_id = $2))
         ORDER BY m.name",
    )
    .bind(schema_id)
    .bind(table_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;

    let mut treatment = None;
    for name in names {
        let (mapping, template) = xml::service::mapping_on(connection, schema_id, &name).await?;
        if !template.root.matches(Some(INVOICE), "Invoice") {
            continue;
        }
        let code = type_template(mapping, &template)?;
        for (index, scope) in template.scopes.iter().enumerate() {
            if scope.table_id != table_id || !scope.direction.exports() {
                continue;
            }
            let Some(root) = owner(connection, &template, index, record_id).await? else {
                continue;
            };
            let kind = if let Some(code) = &code {
                let (xml, _) =
                    xml::service::export_template_on(connection, schema_id, code, root).await?;
                if Node(&xml::parse(&xml)?).optional_value("InvoiceTypeCode")? == Some("384") {
                    Treatment::Correction
                } else {
                    Treatment::Ordinary
                }
            } else {
                Treatment::Ordinary
            };
            if treatment.replace(kind).is_some_and(|prior| prior != kind) {
                return Err(conflict());
            }
            if kind == Treatment::Ordinary
                && issued_correction(connection, schema_id, template.scopes[0].table_id, root)
                    .await?
            {
                return Err(i18n::status(
                    Code::FailedPrecondition,
                    "server-correction-reclassified",
                ));
            }
            // A header edit does not replay the posting rules skipped when
            // its correction lines were written. Compare effective codes so
            // defaults and a change of the type link behave like an export.
            if kind == Treatment::Ordinary && index == 0 && template.scopes.len() > 1
                && let (Some(previous), Some(code)) = (previous, &code)
            {
                let before = xml::root_text_record(connection, code, root, previous).await?;
                let before = xml::service::render(code, &before)?;
                if super::is_correction(&xml::parse(&before)?)
                    && tree_matches(connection, schema_id, &template, index, root, TreeCheck::AutomaticChildren).await?
                {
                    return Err(i18n::status(
                        Code::FailedPrecondition,
                        "server-correction-unposted-lines",
                    ));
                }
            }
            if kind == Treatment::Correction
                && tree_matches(connection, schema_id, &template, index, record_id, TreeCheck::Posted).await?
            {
                return Err(i18n::status(
                    Code::FailedPrecondition,
                    "server-correction-posted",
                ));
            }
        }
    }
    Ok(treatment == Some(Treatment::Correction))
}

pub(in crate::modules::einvoicing) enum Records<'a> {
    Live(&'a Template),
    Snapshot(&'a str, &'a [SourceRecord]),
}

/// A channel might be set up after a row was posted. Check again at issue
/// and submission, using the captured collection IDs for document revisions.
pub(in crate::modules::einvoicing) async fn was_posted(
    connection: &mut PgConnection,
    schema_id: i64,
    root_id: i64,
    records: Records<'_>,
) -> Result<bool, Status> {
    let installed: bool = sqlx::query_scalar("SELECT to_regclass('journal_lines') IS NOT NULL")
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    if !installed {
        return Ok(false);
    }
    match records {
        Records::Live(template) => tree_matches(connection, schema_id, template, 0, root_id, TreeCheck::Posted).await,
        Records::Snapshot(mapping, sources) => {
            let (_, template) = xml::service::mapping_on(connection, schema_id, mapping).await?;
            for scope in template
                .scopes
                .iter()
                .filter(|scope| scope.direction.exports())
            {
                let ids = sources
                    .iter()
                    .filter(|source| source.table_def_id == scope.table_id)
                    .map(|source| source.record_id)
                    .collect::<Vec<_>>();
                if posted(connection, schema_id, scope.table_id, &ids).await? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests;
