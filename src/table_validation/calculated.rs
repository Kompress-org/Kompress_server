//! Explain a failed formula using the effective row and the formula's saved inputs.
use std::collections::{BTreeMap, BTreeSet};

use common::grpc_error::{ERROR_REASON_METADATA_KEY, with_import_row_problem};
use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::ImportRowProblem;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::auth::rbac::guard::readable_table_definitions;
use crate::capabilities::{ColumnPresentationContext, for_table_on};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::error::internal;
use crate::steel::snapshot::LinkedInputs;
use crate::table_script::derived::{DerivedColumn, DerivedModel, Input};

const REASON: &str = "calculated-check";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckSite {
    Current,
    Dependent,
}

pub(crate) fn is_failure(status: &Status) -> bool {
    status
        .metadata()
        .get(ERROR_REASON_METADATA_KEY)
        .is_some_and(|reason| reason == REASON)
}

#[derive(Default)]
struct Explanation {
    context: String,
    description: Option<String>,
    check: Option<String>,
    empty: BTreeMap<Option<String>, BTreeSet<String>>,
}

impl Explanation {
    fn status(self) -> Status {
        let (summary, text) = match (self.description.as_deref().map(str::trim), self.check) {
            (Some(description), _) if !description.is_empty() => {
                let mut text = description.to_owned();
                if !text.ends_with(['.', '!', '?', '…']) {
                    text.push('.');
                }
                ("description", text)
            }
            (_, Some(name)) => ("named", name),
            _ => ("private", String::new()),
        };

        let mut table = String::new();
        let mut columns = Vec::new();
        let single = self.empty.len() == 1;
        for (source, fields) in self.empty {
            let names = fields.into_iter().collect::<Vec<_>>().join(", ");
            match source {
                Some(name) if single => {
                    table = name;
                    columns.push(names);
                }
                Some(name) => columns.push(format!("{name} ({names})")),
                None => columns.push(names),
            }
        }
        let location = if columns.is_empty() {
            "none"
        } else if table.is_empty() {
            "here"
        } else {
            "linked"
        };
        let mut status = crate::i18n::status_args(
            Code::InvalidArgument,
            "server-calculated-check",
            &[
                ("context", self.context),
                ("summary", summary.into()),
                ("text", text),
                ("location", location.into()),
                ("table", table),
                ("columns", columns.join(", ")),
            ],
        );
        status.metadata_mut().insert(
            ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(REASON),
        );
        let problem = ImportRowProblem {
            title: status.message().to_owned(),
            ..Default::default()
        };
        with_import_row_problem(status, &problem)
    }
}

// Follow saved physical references, including the links an aggregate travels.
// UNION stops cycles. A count needs a table even though it has no value column.
// Keep unresolved hops so a missing source cannot make a description public.
async fn sources(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    output: &str,
) -> Result<Vec<(Option<i64>, Option<String>)>, Status> {
    sqlx::query_as(
        "WITH RECURSIVE inputs(table_id, name) AS (
             SELECT $1::bigint, $2::text
             UNION
             SELECT edge.table_id, edge.name
             FROM inputs i
             JOIN table_definition_columns c ON c.table_definition_id = i.table_id
                 AND c.physical_name = i.name AND c.child_link_column_id IS NULL
             LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
             LEFT JOIN table_scripts s ON s.table_definitions_id = i.table_id AND s.target_column = i.name
             LEFT JOIN script_dependencies d ON d.script_id = s.id
             CROSS JOIN LATERAL (
                 SELECT CASE WHEN d.context_info ? 'column' THEN d.target_table_id END, d.context_info ->> 'column'
                 WHERE d.id IS NOT NULL
                 UNION ALL
                 SELECT col.table_definition_id, col.physical_name FROM table_definition_columns col
                 WHERE col.id IN (p.source_column_id, p.link_column_id, d.link_column_id)
                 UNION ALL
                 SELECT t.id, step.field
                 FROM jsonb_array_elements(d.context_info -> 'path') hop
                 CROSS JOIN LATERAL (VALUES (hop ->> 'to_table', NULL::text),
                                            (hop ->> 'fk_source_table', hop ->> 'fk_column')) step(name, field)
                 LEFT JOIN active_table_definitions t ON t.schema_id = s.schema_id AND t.table_name = step.name
             ) edge(table_id, name)
         )
         SELECT table_id, name FROM inputs",
    ).bind(table).bind(output).fetch_all(&mut **tx).await.map_err(internal)
}

#[derive(sqlx::FromRow)]
struct Label {
    owner: i64,
    table_name: String,
    physical: String,
    display: String,
    #[sqlx(try_from = "String")]
    field_type: common::field_type::FieldType,
    hidden_from_forms: bool,
    live_projection: bool,
    live_link: bool,
}

pub(crate) async fn reject(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    site: CheckSite,
    model: &DerivedModel,
    check: &DerivedColumn,
    row: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
) -> Result<(), Status> {
    let details: Option<(String, Option<String>)> = sqlx::query_as(
        "SELECT u.role, s.description FROM table_scripts s JOIN users u ON u.id = $1
         WHERE s.table_definitions_id = $2 AND s.target_column = $3",
    ).bind(actor).bind(table).bind(&check.output).fetch_optional(&mut **tx).await.map_err(internal)?;
    let Some((role, description)) = details else {
        return Err(Explanation::default().status());
    };

    let inputs = sources(tx, table, &check.output).await?;
    let ids = inputs.iter().filter_map(|(id, _)| *id).collect::<Vec<_>>();
    let readable = readable_table_definitions(&mut **tx, &role, &ids).await?;
    if !readable.contains(&table) {
        return Err(Explanation::default().status());
    }
    let labels: Vec<Label> = sqlx::query_as(
        "SELECT t.id AS owner, t.table_name, c.physical_name AS physical, c.display_name AS display,
                c.field_type, c.hidden_from_forms, (p.mode = $3 AND NOT p.overridable) IS TRUE AS live_projection,
                (l.mode = $3) IS TRUE AS live_link
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
         LEFT JOIN table_definition_links l ON l.column_id = c.id
         WHERE t.id = ANY($1) AND c.physical_name = ANY($2) AND c.child_link_column_id IS NULL
         ORDER BY t.id",
    )
    .bind(readable.iter().copied().collect::<Vec<_>>())
    .bind(inputs.iter().filter_map(|(_, name)| name.as_deref()).collect::<Vec<_>>())
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut **tx).await.map_err(internal)?;

    let mut visible = BTreeMap::new();
    for columns in labels.chunk_by(|a, b| a.owner == b.owner) {
        let selected = for_table_on(tx, columns[0].owner).await?;
        for field in columns {
            if selected.column_visible(&ColumnPresentationContext {
                table_name: &field.table_name,
                physical_name: &field.physical,
                public_name: &field.display,
                logical_type: Some(&field.field_type),
            })? {
                visible.insert((field.owner, field.physical.as_str()), field);
            }
        }
    }
    let label = |owner, name: &str| {
        visible.get(&(owner, name)).copied().filter(|c| !c.hidden_from_forms)
    };
    let mut explanation = Explanation::default();
    // Free text and even the check's name can identify a restricted source.
    let all_readable = inputs.iter().all(|(id, name)| {
        let Some(id) = *id else { return false };
        readable.contains(&id) && name.as_deref().is_none_or(|name| {
            (id == table && name == check.output) || label(id, name).is_some()
        })
    });
    if all_readable && let Some(output) = visible.get(&(table, check.output.as_str())) {
        explanation.description = description;
        explanation.check = (!output.hidden_from_forms).then(|| output.display.clone());
    }

    for input in &check.inputs {
        // The effective cell is authoritative for copies and overrides. Only a
        // live projection can be corrected by changing the source record.
        let origin = match input {
            Input::SameRow(key) | Input::Presence(key) => {
                if row.get(key).is_some_and(|value| !value.is_empty()) { continue; }
                let Some(field) = label(table, key) else { continue };
                if field.live_projection {
                    model.columns.iter().find(|column| column.output == *key)
                        .and_then(|column| column.inputs.iter().find(|i| matches!(i, Input::LinkedRow { .. })))
                        .ok_or_else(|| internal("Missing projection source"))?
                } else {
                    input
                }
            }
            Input::LinkedRow { link_column, .. } => {
                if !label(table, link_column).is_some_and(|field| field.live_link) { continue; }
                input
            }
        };
        let field = match origin {
            Input::SameRow(key) | Input::Presence(key) => label(table, key),
            Input::LinkedRow { link_column, column } => {
                if row.get(link_column).and_then(Cell::link_id).is_none() {
                    label(table, link_column)
                } else {
                    let (_, target) = model.linked_table(table, link_column)?;
                    label(target, column)
                }
            }
        };
        let Some(field) = field else { continue };
        if matches!(input, Input::LinkedRow { .. }) && model.input_present(tx, table, input, row, linked).await? {
            continue;
        }
        let source = (field.owner != table).then(|| field.table_name.clone());
        explanation.empty.entry(source).or_default().insert(field.display.clone());
    }
    if site == CheckSite::Dependent && let Some(owner) = labels.iter().find(|c| c.owner == table) {
        if let Some(local) = explanation.empty.remove(&None) {
            explanation.empty.entry(Some(owner.table_name.clone())).or_default().extend(local);
        } else {
            explanation.context = format!("{}: ", owner.table_name);
        }
    }
    Err(explanation.status())
}
