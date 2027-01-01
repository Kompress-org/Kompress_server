//! Compile the binding metadata for a document template without reading any
//! business rows. The caller supplies one immutable source for all values.

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use common::proto::kompress::document_data::DocumentPdf;
use common::text_pdf::TextPdfLayout;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};

use crate::documents::{DocumentFormat, rendering};
pub(crate) use crate::documents::rendering::Purpose;
use super::{authorize_plan, load_plan, repo, set_path, templates};

#[derive(Serialize)]
pub(crate) struct Binding {
    relative: String,
    pub column: String,
    pub source: Vec<(i64, String)>,
}

#[derive(Serialize)]
pub(crate) struct Scope {
    pub table: i64,
    pub parent: String,
    key: String,
    pub link: Option<String>,
    pub fields: Vec<Binding>,
}

pub(crate) struct Template {
    pub scopes: BTreeMap<String, Scope>,
    source: String,
    format: DocumentFormat,
    layout: Option<TextPdfLayout>,
}

pub(crate) trait Rows {
    fn value(&self, table: i64, row: i64, binding: &Binding) -> Result<Value, tonic::Status>;
    fn children(
        &self, parent: i64, row: i64, table: i64, link: &str,
    ) -> Result<&[i64], tonic::Status>;
}

impl Template {
    fn data(&self, rows: &impl Rows, path: &str, record: i64) -> Result<Value> {
        let scope = &self.scopes[path];
        let mut data = json!({});
        for field in &scope.fields {
            let value = rows.value(scope.table, record, field)?;
            set_path(&mut data, &field.relative, value)?;
        }
        for (child_path, child) in &self.scopes {
            let Some(link) = &child.link else { continue };
            if child.parent != path { continue; }
            let ids = rows.children(scope.table, record, child.table, link)?;
            repo::validate_collection_size(child_path, ids.len())?;
            let items = ids.iter().map(|&id| self.data(rows, child_path, id))
                .collect::<Result<Vec<_>>>()?;
            set_path(&mut data, &child.key, Value::Array(items))?;
        }
        Ok(data)
    }

    pub(crate) fn prepare(self, rows: &impl Rows, record: i64) -> Result<Printable> {
        let data = self.data(rows, "", record)?;
        Ok(match self.format {
            DocumentFormat::PlainText => Printable::Text(self.source, data, self.layout.unwrap_or_default()),
            DocumentFormat::Typst => Printable::Typst(self.source, data),
        })
    }
}

/// A complete renderer input. There is no database connection or live row
/// lookup left by the time the worker starts.
#[derive(PartialEq)]
pub(crate) enum Printable {
    Text(String, Value, TextPdfLayout),
    Typst(String, Value),
}

impl Printable {
    pub(crate) async fn pdf(&self, date: &str, purpose: Purpose) -> Result<DocumentPdf, tonic::Status> {
        match self {
            Self::Text(source, data, layout) => {
                let text = crate::modules::documents::template::render(source, data)?;
                if text.is_empty() {
                    return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-outgoing-empty-template"));
                }
                rendering::frozen(rendering::Input::Text(&text, layout), date, purpose).await
            }
            Self::Typst(source, data) => {
                rendering::frozen(rendering::Input::Typst(source, &data.to_string()), date, purpose).await
            }
        }
    }
}

pub(crate) async fn template(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    template: &crate::documents::attached::Attached,
    root: i64,
) -> Result<Template> {
    let plan = load_plan(tx, template.schema, template.template_revision_id, root).await?;
    authorize_plan(tx, role, &plan).await?;
    let missing = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-printed-template");
    let revision = templates::get_on(tx, template.template_revision_id).await?.ok_or_else(missing)?;
    let ids = plan.bindings.iter().flat_map(|binding| {
        std::iter::once(binding.column).chain(binding.source.iter().map(|step| step.target.column))
    }).collect::<Vec<_>>();
    let names = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, physical_name FROM table_definition_columns WHERE id = ANY($1)",
    ).bind(&ids).fetch_all(&mut **tx).await?.into_iter().collect::<HashMap<_, _>>();
    let name = |id| names.get(&id).cloned().ok_or_else(missing);
    let mut scopes = BTreeMap::new();
    for (path, scope) in plan.scopes {
        let link = if path.is_empty() { None } else { Some(plan.links[&path].clone()) };
        scopes.insert(path, Scope {
            table: scope.table, parent: scope.parent, key: scope.key, link, fields: Vec::new(),
        });
    }
    for binding in plan.bindings {
        let mut source = Vec::new();
        for step in binding.source {
            source.push((step.target.table, name(step.target.column)?));
        }
        scopes.get_mut(&binding.scope).ok_or_else(missing)?.fields.push(Binding {
            relative: binding.relative,
            column: name(binding.column)?,
            source,
        });
    }
    Ok(Template { scopes, source: revision.source_code, format: revision.format, layout: revision.pdf_layout })
}
