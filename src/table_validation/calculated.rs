//! Explain a failed formula using the effective row and the formula's saved inputs.
use std::collections::{BTreeMap, BTreeSet};

use common::grpc_error::{ERROR_REASON_METADATA_KEY, with_import_row_problem};
use common::proto::kompress::tables_data::ImportRowProblem;
use sqlx::{Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::auth::rbac::guard::readable_table_definitions;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::error::internal;
use crate::steel::snapshot::LinkedInputs;
use crate::table_script::derived::{DerivedColumn, DerivedModel, Input};

const REASON: &str = "calculated-check";

pub(crate) fn is_failure(status: &Status) -> bool {
    status
        .metadata()
        .get(ERROR_REASON_METADATA_KEY)
        .is_some_and(|reason| reason == REASON)
}

#[derive(Default)]
struct Explanation {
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

pub(crate) async fn reject(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    model: &DerivedModel,
    check: &DerivedColumn,
    row: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
) -> Result<(), Status> {
    let details: Option<(String, Option<String>, Vec<i64>)> = sqlx::query_as(
        "SELECT u.role, s.description,
                ARRAY(SELECT DISTINCT target_table_id FROM script_dependencies WHERE script_id = s.id)
         FROM table_scripts s JOIN users u ON u.id = $1
         WHERE s.table_definitions_id = $2 AND s.target_column = $3",
    ).bind(actor).bind(table).bind(&check.output).fetch_optional(&mut **tx).await.map_err(internal)?;
    let Some((role, description, dependencies)) = details else {
        return Err(Explanation::default().status());
    };

    let mut sources = BTreeSet::from([table]);
    sources.extend(dependencies);
    let mut inputs = Vec::new();
    for input in &check.inputs {
        // A projection already holds the value seen by Steel. Follow its link
        // for the label only, never replace a pinned value with a fresh read.
        let origin = match input {
            Input::SameRow(name) | Input::Presence(name)
                if model.projection_outputs().contains(name) =>
            {
                model
                    .columns
                    .iter()
                    .find(|column| column.output == *name)
                    .and_then(|column| {
                        column
                            .inputs
                            .iter()
                            .find(|i| matches!(i, Input::LinkedRow { .. }))
                    })
                    .ok_or_else(|| internal("Missing projection source"))?
            }
            _ => input,
        };
        let (owner, name) = match origin {
            Input::SameRow(name) | Input::Presence(name) => (table, name),
            Input::LinkedRow {
                link_column,
                column,
            } => {
                let (_, target) = model.linked_table(table, link_column)?;
                sources.insert(target);
                if row.get(link_column).and_then(Cell::link_id).is_none() {
                    (table, link_column)
                } else {
                    (target, column)
                }
            }
        };
        inputs.push((input, owner, name));
    }
    let ids = sources.into_iter().collect::<Vec<_>>();
    let readable = readable_table_definitions(&mut **tx, &role, &ids).await?;
    if !readable.contains(&table) {
        return Err(Explanation::default().status());
    }
    let labels: Vec<(i64, String, String, String)> = sqlx::query_as(
        "SELECT t.id, c.physical_name, t.table_name, c.display_name
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         WHERE t.id = ANY($1) AND c.physical_name = ANY($2)
           AND c.child_link_column_id IS NULL AND NOT c.hidden_from_forms",
    )
    .bind(readable.iter().copied().collect::<Vec<_>>())
    .bind(
        inputs
            .iter()
            .map(|(_, _, name)| name.as_str())
            .collect::<Vec<_>>(),
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut explanation = Explanation {
        // Free text may itself name an input on a restricted table.
        description: description.filter(|_| readable.len() == ids.len()),
        check: Some(model.display(table, &check.output)?.to_owned()),
        ..Default::default()
    };
    for (input, owner, name) in inputs {
        let Some((_, _, table_name, label)) = labels
            .iter()
            .find(|(id, field, ..)| *id == owner && field == name)
        else {
            continue;
        };
        let empty = match input {
            Input::SameRow(key) | Input::Presence(key) => row.get(key).is_none_or(Cell::is_empty),
            Input::LinkedRow { .. } => !model.input_present(tx, table, input, row, linked).await?,
        };
        if empty {
            let source = (owner != table).then(|| table_name.clone());
            explanation
                .empty
                .entry(source)
                .or_default()
                .insert(label.clone());
        }
    }
    Err(explanation.status())
}
