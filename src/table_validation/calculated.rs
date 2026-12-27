//! Explain a failed formula using the effective row and the formula's saved inputs.
use std::collections::{BTreeMap, BTreeSet};

use common::grpc_error::{ERROR_REASON_METADATA_KEY, with_import_row_problem};
use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::table_validation::CountMode;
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
    Dependent(i64),
}

#[derive(Clone, Copy)]
pub(crate) enum Reason {
    Allowed,
    Empty,
    Required,
    MissingInput,
    TooShort(u32, CountMode),
    TooLong(u32, CountMode),
    Pattern,
    Mask,
    Range,
    Type,
    Formula,
    Unique,
    Combination,
}

pub(crate) fn is_failure(status: &Status) -> bool {
    status
        .metadata()
        .get(ERROR_REASON_METADATA_KEY)
        .is_some_and(|reason| reason == REASON)
}

impl Reason {
    fn message(self, original: &Status, table: &str, column: &str, disclose: bool) -> String {
        use crate::i18n::text_args;
        let mut args = vec![("table", table.to_owned()), ("label1", column.to_owned())];
        let key = match self {
            Self::TooShort(limit, mode) | Self::TooLong(limit, mode) => {
                let unit = match mode {
                    CountMode::Bytes => "server-import-unit-bytes",
                    CountMode::DisplayWidth => "server-import-unit-width",
                    _ => "server-import-unit-characters",
                };
                args.push(("limit", limit.to_string()));
                args.push(("label2", text_args(unit, &[])));
                if matches!(self, Self::TooLong(..)) { "server-calculated-long" } else { "server-calculated-short" }
            }
            Self::Allowed => "server-calculated-option",
            Self::Empty => "server-calculated-empty",
            Self::Required => "server-calculated-required",
            Self::Range => "server-calculated-range",
            Self::Type if original.code() != Code::InvalidArgument => "server-calculated-type",
            Self::Formula if original.code() == Code::Internal => "server-calculated-formula",
            Self::Unique => "server-calculated-unique",
            // Keep the original character and position, mask, linked row,
            // unique group or execution diagnostic, including its translation.
            _ if disclose => {
                args.push(("detail1", original.message().to_owned()));
                "server-calculated-rule"
            }
            Self::MissingInput => "server-calculated-input",
            Self::Combination => "server-calculated-combination",
            Self::Mask | Self::Pattern => "server-calculated-format",
            Self::Type => "server-calculated-type",
            Self::Formula => "server-calculated-formula",
        };
        text_args(key, &args)
    }
}

fn failure(mut status: Status, mut problem: ImportRowProblem) -> Status {
    status.metadata_mut().insert(
        ERROR_REASON_METADATA_KEY, tonic::metadata::MetadataValue::from_static(REASON),
    );
    problem.title = status.message().to_owned();
    with_import_row_problem(status, &problem)
}

fn restricted(code: Code) -> Status {
    failure(crate::i18n::status(code, "server-calculated-restricted"), Default::default())
}

// A caption can itself include links. Check the same path that the row
// label reader follows, including links with a saved caption.
async fn caption(
    tx: &mut Transaction<'_, Postgres>,
    role: &str,
    table: i64,
    id: i64,
) -> Result<String, Status> {
    use crate::catalog::shared::link_paths;
    let targets: Vec<i64> = sqlx::query_scalar(
        "WITH RECURSIVE labels(id, depth) AS (
             SELECT $1::bigint, 0
             UNION
             SELECT l.linked_table_id, labels.depth + 1
             FROM labels JOIN active_table_definitions t ON t.id = labels.id
             JOIN table_definition_columns c ON c.table_definition_id = t.id AND c.display_name = ANY(t.row_display_columns)
             JOIN table_definition_links l ON l.column_id = c.id
             WHERE labels.depth < $2
         )
         SELECT DISTINCT id FROM labels",
    ).bind(table).bind(link_paths::MAX_DEPTH as i32).fetch_all(&mut **tx).await.map_err(internal)?;
    if readable_table_definitions(&mut **tx, role, &targets).await?.len() != targets.len() {
        return Ok(String::new());
    }
    let mut labels = link_paths::label_rows(
        tx, table, &[(id, 0)], None, link_paths::MAX_DEPTH, crate::column_types::temporal::InstantText::Canonical,
    ).await?;
    Ok(link_paths::joined(&labels.remove(&(id, 0)).unwrap_or_default()))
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
    ordinal: i32,
    #[sqlx(try_from = "String")]
    field_type: common::field_type::FieldType,
    hidden_from_forms: bool,
    live_projection: bool,
    fixed_projection: bool,
    calculated: bool,
}

pub(crate) async fn reject<T>(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    site: CheckSite,
    reason: Reason,
    original: Status,
    model: &DerivedModel,
    check: &DerivedColumn,
    row: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
) -> Result<T, Status> {
    use crate::i18n::{status_args, text_args};
    let (role, owner, description): (Option<String>, String, Option<String>) = sqlx::query_as(
        "SELECT u.role, t.table_name, s.description
         FROM table_scripts s JOIN table_definitions t ON t.id = s.table_definitions_id
         LEFT JOIN users u ON u.id = $1
         WHERE s.table_definitions_id = $2 AND s.target_column = $3",
    ).bind(actor).bind(table).bind(&check.output).fetch_one(&mut **tx).await.map_err(internal)?;
    let inputs = sources(tx, table, &check.output).await?;
    let ids = inputs.iter().filter_map(|(id, _)| *id).collect::<Vec<_>>();
    let mut readable = if let Some(role) = &role {
        readable_table_definitions(&mut **tx, role, &ids).await?
    } else {
        // A system writer can explain its own calculation, never a linked row.
        std::collections::HashSet::from([table])
    };
    let code = match (reason, original.code()) {
        (Reason::Type | Reason::Range | Reason::Formula, Code::Internal) => Code::InvalidArgument,
        (_, code) => code,
    };
    let can_read_record = role.is_some() && readable.contains(&table);
    if !readable.contains(&table) {
        if site != CheckSite::Current || !crate::auth::rbac::guard::may_write_definition(
            &mut **tx, role.as_deref().unwrap_or_default(), table,
        ).await? {
            return Err(restricted(code));
        }
        readable.insert(table);
    }
    let labels: Vec<Label> = sqlx::query_as(
        "SELECT t.id AS owner, t.table_name, c.physical_name AS physical, c.display_name AS display, c.ordinal,
                c.field_type, c.hidden_from_forms, (p.mode = $3 AND NOT p.overridable) IS TRUE AS live_projection,
                p.overridable IS FALSE AS fixed_projection,
                EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = t.id AND s.target_column = c.physical_name) AS calculated
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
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
    let label = |owner, name: &str| visible.get(&(owner, name)).copied();
    let reads_own_link = !can_read_record && model.columns.iter().any(|c| {
        label(table, &c.output).is_some() && c.inputs.iter().any(|input| {
            matches!(input, Input::LinkedRow { link_column, .. }
                if model.linked_table(table, link_column).is_ok_and(|(_, target)| target == table))
        })
    });
    let disclose = !reads_own_link && inputs.iter().all(|(id, name)| {
        let Some(id) = *id else { return false };
        readable.contains(&id) && name.as_deref().is_none_or(|name| label(id, name).is_some())
    });
    let output = label(table, &check.output).filter(|_| disclose || role.is_none());
    let hidden_check = output.is_some_and(|field| field.hidden_from_forms);
    let description = description.as_deref().map(str::trim).filter(|s| disclose && !s.is_empty());
    let description_only = hidden_check && matches!(reason, Reason::Allowed | Reason::Empty) && description.is_some();
    let message = if description_only {
        String::new()
    } else {
        let column = output.map(|field| field.display.clone())
            .unwrap_or_else(|| text_args("server-calculated-value", &[]));
        reason.message(&original, &owner, &column, disclose)
    };
    let problem = if disclose {
        common::grpc_error::import_row_problem(&original).unwrap_or_default()
    } else {
        ImportRowProblem::default()
    };
    let mut text = String::new();
    if let Some(description) = description {
        if !description_only { text.push('\n'); }
        text.push_str(description);
        if !description.ends_with(['.', '!', '?', '…']) { text.push('.'); }
    }

    let mut empty = BTreeMap::new();
    let mut hidden = BTreeSet::new();
    let mut can_fill = false;
    let mut pending = Vec::new();
    if matches!(reason, Reason::Allowed | Reason::Empty | Reason::Required | Reason::MissingInput) {
        pending.extend(check.inputs.iter().cloned());
    }
    let mut seen = BTreeSet::new();
    while let Some(input) = pending.pop() {
        if !seen.insert(input.clone()) { continue; }
        let (source, field) = match &input {
            Input::SameRow(key) | Input::Presence(key) => {
                // Inherited requirements run before any stale intermediate
                // values are replaced. Follow those formulas to editable inputs.
                let filled = row.get(key).is_some_and(|value| !value.is_empty());
                if (!filled || matches!(reason, Reason::MissingInput)) && let Some(parent) = model.script(key) {
                    pending.extend(parent.inputs.iter().cloned());
                    continue;
                }
                if filled { continue; }
                let Some(field) = label(table, key) else { continue };
                if field.live_projection {
                    let projection = model.columns.iter().find(|c| c.output == *key)
                        .ok_or_else(|| internal("Missing projection source"))?;
                    pending.extend(projection.inputs.iter().filter(|i| matches!(i, Input::LinkedRow { .. })).cloned());
                    continue;
                }
                (None, field)
            }
            Input::LinkedRow { link_column, column } => {
                let Some(link) = label(table, link_column) else { continue };
                if row.get(link_column).and_then(Cell::link_id).is_none() {
                    (None, link)
                } else {
                    let (_, target) = model.linked_table(table, link_column)?;
                    if target == table && !can_read_record { continue; }
                    let Some(field) = label(target, column) else { continue };
                    if model.input_present(tx, table, &input, row, linked).await? { continue; }
                    if field.calculated {
                        // Read the inputs through the same link so a copy stays
                        // at the version which supplied the failed calculation.
                        let source = DerivedModel::load(tx, target).await?;
                        if let Some(parent) = source.script(column) {
                            for name in source.own_row_inputs(&parent.output) {
                                pending.push(Input::LinkedRow { link_column: link_column.clone(), column: name.to_owned() });
                            }
                            continue;
                        }
                    }
                    (Some((link.ordinal, &link.display, &field.table_name)), field)
                }
            }
        };
        let entry = (field.ordinal, field.display.as_str());
        if field.hidden_from_forms { hidden.insert(entry); }
        can_fill |= !field.hidden_from_forms && !field.fixed_projection && !field.calculated;
        empty.entry(source).or_insert_with(BTreeSet::new).insert(entry);
    }
    let mut details = Vec::new();
    let mut highlight = Vec::new();
    for (source, fields) in empty {
        let fields = fields.into_iter().map(|(_, name)| name).collect::<Vec<_>>();
        let columns = fields.join(", ");
        let line = match source {
            None => {
                if site == CheckSite::Current { highlight = fields; }
                text_args("server-calculated-local", &[("columns", columns)])
            }
            Some((_, link, table)) => {
                let source = if link == table { table.clone() } else { format!("{link} → {table}") };
                text_args("server-calculated-linked", &[("source", source), ("columns", columns)])
            }
        };
        details.push(line);
    }
    if hidden_check {
        if !description_only && !can_fill {
            details.push(text_args("server-calculated-hidden", &[]));
        }
    } else {
        for (_, column) in hidden {
            details.push(text_args("server-calculated-hidden-input", &[("column", column.to_owned())]));
        }
    }
    let mut args: Vec<(&'static str, String)> = vec![
        ("detail1", message), ("text", text),
        ("detail2", details.into_iter().map(|line| format!("\n{line}")).collect()),
        ("inputs", serde_json::to_string(&highlight).map_err(internal)?),
        ("table", owner),
    ];
    let key = match site {
        CheckSite::Current => "server-calculated-check",
        CheckSite::Dependent(id) => record_key(tx, role.as_deref(), table, id, &mut args).await?,
    };
    Err(failure(status_args(code, key, &args), problem))
}

// Managed inserts use CURRENT_TIMESTAMP, which stays fixed through the
// transaction and its savepoints, even if the new row has since been updated.
pub(crate) async fn just_inserted(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    row: i64,
) -> Result<bool, Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} record WHERE id = $1 AND created_at = CURRENT_TIMESTAMP)",
        source.read_sql(),
    ))).bind(row).fetch_one(&mut **tx).await.map_err(internal)
}

async fn record_key(
    tx: &mut Transaction<'_, Postgres>,
    role: Option<&str>,
    table: i64,
    id: i64,
    args: &mut Vec<(&'static str, String)>,
) -> Result<&'static str, Status> {
    if just_inserted(tx, table, id).await? {
        return Ok("server-calculated-new");
    }
    args.push(("number", id.to_string()));
    if let Some(role) = role {
        let caption = caption(tx, role, table, id).await?;
        if !caption.is_empty() {
            args.push(("caption", caption));
            return Ok("server-calculated-record");
        }
    }
    Ok("server-calculated-number")
}

// A dependent row can also be rejected by a module or an ordinary rule.
pub(crate) async fn related(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    owner: &str,
    id: i64,
    original: Status,
) -> Result<Status, Status> {
    if is_failure(&original) || !matches!(original.code(), Code::InvalidArgument | Code::FailedPrecondition) {
        return Ok(original);
    }
    let role: Option<String> = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_optional(&mut **tx).await.map_err(internal)?;
    if let Some(role) = &role && !readable_table_definitions(&mut **tx, role, &[table]).await?.contains(&table) {
        return Ok(restricted(original.code()));
    }
    let mut args = vec![("table", owner.to_owned()), ("detail1", original.message().to_owned()),
        ("text", String::new()), ("detail2", String::new())];
    let key = record_key(tx, role.as_deref(), table, id, &mut args).await?;
    let problem = common::grpc_error::import_row_problem(&original).unwrap_or_default();
    Ok(failure(crate::i18n::status_args(original.code(), key, &args), problem))
}
