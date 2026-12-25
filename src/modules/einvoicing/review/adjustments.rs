//! An adjustment has two routes to a document: the currency link and its
//! VAT row or invoice line. Check both ends, including rows which affect a
//! VAT sum but are omitted from this document's XML by their other link.
use sqlx::PgConnection;
use std::collections::{BTreeSet, HashMap};
use tonic::Status;

use crate::catalog::shared::schema_qualifier::{qualified_table_name, quote_identifier as quote};
use crate::modules::einvoicing::{
    format::{Issue, Severity},
    received::CAC,
};
use crate::modules::xml::service::Template;

struct Pair<'a> {
    child: i64,
    detail: i64,
    child_document: &'a str,
    child_detail: &'a str,
    detail_document: &'a str,
    path: &'static str,
}

impl Pair<'_> {
    fn mismatch(&self, relations: &HashMap<i64, String>) -> Option<String> {
        let child = relations.get(&self.child)?;
        let detail = relations.get(&self.detail)?;
        let owner = quote(self.child_document);
        let link = quote(self.child_detail);
        let parent = quote(self.detail_document);
        Some(format!(
            "EXISTS (SELECT 1 FROM {child} a
                     WHERE a.deleted = FALSE AND a.{owner} = $1
                       AND NOT EXISTS (SELECT 1 FROM {detail} d WHERE d.id = a.{link} AND d.deleted = FALSE AND d.{parent} = $1))
             OR EXISTS (SELECT 1 FROM {detail} d JOIN {child} a ON a.{link} = d.id
                        WHERE d.deleted = FALSE AND d.{parent} = $1 AND a.deleted = FALSE AND a.{owner} IS DISTINCT FROM $1)"
        ))
    }
}

pub(in crate::modules::einvoicing) async fn check(
    connection: &mut PgConnection,
    schema_id: i64,
    template: &Template,
    record_id: i64,
    linked: &BTreeSet<(i64, Option<i64>)>,
    issues: &mut Vec<Issue>,
) -> Result<(), Status> {
    // Recognize the UBL mapping by its exported repeats, independent of the
    // display names of mappings, channels, tables or columns.
    let top = |name: &str| {
        template
            .root
            .children
            .iter()
            .find(|e| e.matches(Some(CAC), name))
    };
    let line = top("InvoiceLine").or_else(|| top("CreditNoteLine"));
    let line_scope = line
        .and_then(|e| e.repeat)
        .filter(|r| r.exports)
        .map(|r| r.scope);
    let vat_scope = top("TaxTotal")
        .and_then(|e| {
            e.children
                .iter()
                .find(|c| c.matches(Some(CAC), "TaxSubtotal"))
        })
        .and_then(|e| e.repeat)
        .filter(|r| r.exports)
        .map(|r| r.scope);
    let header = top("AllowanceCharge")
        .and_then(|e| e.repeat)
        .filter(|r| r.exports)
        .map(|r| r.scope);
    let nested = line
        .and_then(|e| {
            e.children
                .iter()
                .find(|c| c.matches(Some(CAC), "AllowanceCharge"))
        })
        .and_then(|e| e.repeat)
        .filter(|r| r.exports)
        .map(|r| r.scope);
    if header.is_none() && nested.is_none() {
        return Ok(());
    }
    let Some(detail_scope) = line_scope.or(vat_scope) else {
        return Ok(());
    };
    let root = &template.scopes[0];
    let via = template.scopes[detail_scope].via.as_deref();
    let (owner, id) = if let Some(via) = via {
        // The correction reads the already accepted original. A missing
        // original is reported separately by the existing acceptance check.
        let Some((_, target)) = root.linked.iter().find(|(col, _)| col == via) else {
            return Ok(());
        };
        let Some((_, Some(id))) = linked.iter().find(|(table, _)| *table == target.id) else {
            return Ok(());
        };
        (target.id, *id)
    } else {
        (root.table_id, record_id)
    };
    let mut pairs = Vec::new();
    for (child, detail, path) in [
        (header, vat_scope, "cac:AllowanceCharge"),
        (
            nested,
            line_scope,
            if top("InvoiceLine").is_some() {
                "cac:InvoiceLine/cac:AllowanceCharge"
            } else {
                "cac:CreditNoteLine/cac:AllowanceCharge"
            },
        ),
    ] {
        let (Some(child), Some(detail)) = (child, detail) else {
            continue;
        };
        let source = &template.scopes[child];
        let target = &template.scopes[detail];
        if target.via.as_deref() != via {
            continue;
        }
        let (Some(child_link), Some(detail_document)) =
            (source.link.as_deref(), target.link.as_deref())
        else {
            continue;
        };
        let (child_document, child_detail) = if source.parent == Some(0)
            && source.via.as_deref() == via
        {
            let Some((vat, _)) = source
                .linked
                .iter()
                .find(|(_, table)| table.id == target.table_id)
            else {
                continue;
            };
            (child_link, vat.as_str())
        } else if source.parent == Some(detail) && source.via.is_none() {
            let Some((doc, _)) = source.linked.iter().find(|(_, table)| table.id == owner) else {
                continue;
            };
            (doc.as_str(), child_link)
        } else {
            continue;
        };
        pairs.push(Pair {
            child: source.table_id,
            detail: target.table_id,
            child_document,
            child_detail,
            detail_document,
            path,
        });
    }
    if pairs.is_empty() {
        return Ok(());
    }
    // Only physical tables managed by this profile. Custom mappings backed
    // by module-owned storage or another profile do not share these semantics.
    let tables: Vec<_> = pairs.iter().flat_map(|p| [p.child, p.detail]).collect();
    let rows = sqlx::query_as::<_, (i64, String, String)>(
        "SELECT t.id, s.name, t.table_name FROM table_definitions t
         JOIN schemas s ON s.id = t.schema_id
         WHERE t.schema_id = $1 AND t.id = ANY($2) AND t.deleted = FALSE
           AND NOT EXISTS (SELECT 1 FROM table_storage_bindings b WHERE b.table_definition_id = t.id)",
    )
    .bind(schema_id)
    .bind(&tables)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let relations = rows
        .into_iter()
        .map(|(table, schema, name)| (table, qualified_table_name(&schema, &name)))
        .collect::<HashMap<_, _>>();
    let mut predicates = Vec::new();
    let mut paths = Vec::new();
    for pair in pairs {
        if let Some(predicate) = pair.mismatch(&relations) {
            paths.push(pair.path);
            predicates.push(predicate);
        }
    }
    if predicates.is_empty() {
        return Ok(());
    }
    let sql = format!("SELECT ARRAY[{}]", predicates.join(", "));
    let failures = sqlx::query_scalar::<_, Vec<bool>>(sqlx::AssertSqlSafe(sql))
        .bind(id)
        .fetch_one(connection)
        .await
        .map_err(crate::error::database)?;
    for (path, failed) in paths.into_iter().zip(failures) {
        if failed {
            issues.push(Issue {
                path: path.into(),
                severity: Severity::Error,
                message:
                    "Link each discount or charge to a VAT row or line from the same document."
                        .into(),
            });
        }
    }
    Ok(())
}
