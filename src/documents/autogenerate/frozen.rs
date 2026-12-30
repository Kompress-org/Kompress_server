//! Compile the binding metadata for a text template without reading any
//! business rows. The caller supplies one immutable source for all values.

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};

use super::{MoneyOutput, authorize_plan, load_plan, repo, set_path, templates};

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
    pub layout: Option<common::text_pdf::TextPdfLayout>,
}

pub(crate) trait Rows {
    fn value(&self, table: i64, row: i64, binding: &Binding) -> Result<&str, tonic::Status>;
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
            set_path(&mut data, &field.relative, Value::String(value.to_owned()))?;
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

    pub(crate) fn render(&self, rows: &impl Rows, record: i64) -> Result<String> {
        let data = self.data(rows, "", record)?;
        Ok(crate::modules::documents_text::template::render(&self.source, &data)?)
    }
}

pub(crate) async fn template(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    template: &crate::documents::attached::Attached,
    root: i64,
) -> Result<Template> {
    let plan = load_plan(tx, template.schema, template.version, root, MoneyOutput::Text).await?;
    authorize_plan(tx, role, &plan).await?;
    let missing = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-printed-template");
    let version = templates::get_on(tx, template.version).await?.ok_or_else(missing)?;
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
    Ok(Template { scopes, source: version.source_code, layout: version.pdf_layout })
}
