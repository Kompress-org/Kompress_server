//! Apply text bindings without opening a Documents draft. Capture linked
//! values and historical references once. Later renders can read only the
//! frozen inputs, even when a new layout has been attached in the meantime.

use super::{DocumentPlan, MoneyOutput, load_plan, authorize_plan, set_path, templates};
use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use tonic::Status;

type Tables = BTreeMap<i64, BTreeMap<i64, BTreeMap<String, String>>>;

fn missing() -> Status {
    crate::i18n::status(tonic::Code::FailedPrecondition, "server-outgoing-frozen-field")
}

struct Input<'a> {
    rows: &'a Tables,
    names: HashMap<i64, String>,
    plan: DocumentPlan,
}

impl Input<'_> {
    fn value(&self, table: i64, row: i64, column: i64) -> Result<&str> {
        let name = self.names.get(&column).ok_or_else(missing)?;
        Ok(self.rows.get(&table).and_then(|rows| rows.get(&row))
            .and_then(|row| row.get(name)).ok_or_else(missing)?)
    }

    fn data(&self, path: &str, record: i64) -> Result<Value> {
        let mut data = json!({});
        for binding in self.plan.bindings.iter().filter(|binding| binding.scope == path) {
            let mut value = self.value(self.plan.scopes[path].table, record, binding.column)?;
            for step in &binding.source {
                if value.is_empty() {
                    break;
                }
                let linked = value.parse::<i64>().map_err(|_| missing())?;
                value = self.value(step.target.table, linked, step.target.column)?;
            }
            set_path(&mut data, &binding.relative, Value::String(value.to_owned()))?;
        }
        let parent = record.to_string();
        for (child_path, child) in self.plan.scopes.iter().filter(|(key, scope)| !key.is_empty() && scope.parent == path) {
            let rows = self.rows.get(&child.table).ok_or_else(missing)?;
            let link = &self.plan.links[child_path];
            let mut items = Vec::new();
            for (&id, row) in rows {
                if row.get(link).ok_or_else(missing)? == &parent {
                    items.push(self.data(child_path, id)?);
                }
            }
            set_path(&mut data, &child.key, Value::Array(items))?;
        }
        Ok(data)
    }
}

pub(crate) enum TextInput<'a> {
    Capture,
    Frozen { rows: &'a Tables, bound: &'a Value },
}

pub(crate) struct FrozenText {
    pub text: String,
    pub layout: Option<common::text_pdf::TextPdfLayout>,
    pub bound: Value,
    pub tables: Vec<i64>,
}

pub(crate) async fn render_frozen(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    template: &crate::documents::attached::Attached,
    root: i64,
    record: i64,
    input: TextInput<'_>,
) -> Result<FrozenText> {
    let plan = load_plan(tx, template.schema, template.version, root, MoneyOutput::Text).await?;
    authorize_plan(tx, role, &plan).await?;
    let version = templates::get_on(tx, template.version).await?.ok_or_else(missing)?;
    let fields = plan.bindings.iter().map(|binding| {
        let path = binding.source.iter().map(|step| (step.target.table, step.target.column)).collect::<Vec<_>>();
        (&binding.scope, &binding.relative, binding.column, path)
    }).collect::<Vec<_>>();
    let stamp = crate::digest::sha256_hex(&serde_json::to_vec(&(fields, &plan.links))?);
    let mut tables = Vec::new();
    let mut references = Vec::new();
    let data = match input {
        TextInput::Capture => {
            // Use the ordinary document reader, including COPIED reference versions.
            let mut sources = super::DocumentSources { values_only: true, ..Default::default() };
            let data = super::hydrate(tx, "", record, &plan, &mut sources).await?;
            references = sources.records;
            tables.extend(references.iter().map(|source| source.table_def_id));
            data
        }
        TextInput::Frozen { bound, .. } if bound["bindings"].as_str() == Some(stamp.as_str()) => bound["data"].clone(),
        TextInput::Frozen { rows, .. } => {
            let ids = plan.bindings.iter().flat_map(|binding| {
                std::iter::once(binding.column).chain(binding.source.iter().map(|step| step.target.column))
            }).collect::<Vec<_>>();
            let names = sqlx::query_as::<_, (i64, String)>(
                "SELECT id, physical_name FROM table_definition_columns WHERE id = ANY($1)",
            ).bind(&ids).fetch_all(&mut **tx).await?.into_iter().collect();
            Input { rows, names, plan }.data("", record)?
        }
    };
    let text = crate::modules::documents_text::template::render(&version.source_code, &data)?;
    Ok(FrozenText {
        text,
        layout: version.pdf_layout,
        bound: json!({"bindings": stamp, "data": data, "sources": references}),
        tables,
    })
}
