//! Explain a failed formula using the effective row and the formula's saved inputs.
use std::collections::{BTreeMap, BTreeSet};

use common::grpc_error::{COMPUTED_VALUE_MISMATCH_REASON, ERROR_REASON_METADATA_KEY, with_import_row_problem};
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

/// Another table's column that fills an input of the checked row.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct InputSource {
    pub target_column: i64,
    pub source_table: i64,
    pub source_column: i64,
    /// The person is saving the source record itself.
    pub saved: bool,
}

// Spaces alone fill in nothing.
pub(crate) fn blank(value: &Cell) -> bool {
    value.is_empty() || matches!(value, Cell::Text(text) if text.trim().is_empty())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckSite<'a> {
    Current,
    Dependent(i64),
    Mapped { record: Option<i64>, sources: &'a [InputSource] },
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

#[cfg(test)]
pub(crate) fn is_failure(status: &Status) -> bool {
    status
        .metadata()
        .get(ERROR_REASON_METADATA_KEY)
        .is_some_and(|reason| reason == REASON)
}

impl Reason {
    fn message(self, original: &Status, table: &str, column: &str, disclose: bool) -> String {
        use crate::i18n::text_args;
        let mut args = vec![("table", table.to_owned()), ("column", column.to_owned())];
        let key = match self {
            Self::TooShort(limit, mode) | Self::TooLong(limit, mode) => {
                let unit = match mode {
                    CountMode::Bytes => "server-import-unit-bytes",
                    CountMode::DisplayWidth => "server-import-unit-width",
                    _ => "server-import-unit-characters",
                };
                args.push(("limit", limit.to_string()));
                args.push(("unit", text_args(unit, &[])));
                if matches!(self, Self::TooLong(..)) { "server-calculated-long" } else { "server-calculated-short" }
            }
            Self::Allowed => "server-calculated-option",
            Self::Empty => "server-calculated-empty",
            Self::Required => "server-calculated-required",
            Self::Range => "server-calculated-range",
            Self::Type => "server-calculated-type",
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
            Self::Formula => "server-calculated-formula",
        };
        let mut message = text_args(key, &args);
        if disclose && matches!(self, Self::Range | Self::Type) {
            message.push('\n');
            message.push_str(original.message());
        }
        message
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
pub(crate) async fn caption(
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
    id: i64,
    owner: i64,
    linked_table: Option<i64>,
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

// Keep each link distinct, including two paths to the same source record.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Hop<'a> {
    ordinal: i32,
    link: &'a str,
    table: &'a str,
    link_id: i64,
    target: i64,
    row: i64,
}

pub(crate) async fn reject<T>(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    site: CheckSite<'_>,
    reason: Reason,
    original: Status,
    model: &DerivedModel,
    check: &DerivedColumn,
    row: &PhysicalRow<Cell>,
    linked: &mut LinkedInputs,
) -> Result<T, Status> {
    use crate::i18n::{status_args, text_args};
    let (role, owner, schema, description): (Option<String>, String, i64, Option<String>) = sqlx::query_as(
        "SELECT u.role, t.table_name, t.schema_id, s.description
         FROM table_scripts s JOIN table_definitions t ON t.id = s.table_definitions_id
         LEFT JOIN users u ON u.id = $1
         WHERE s.table_definitions_id = $2 AND s.target_column = $3",
    ).bind(actor).bind(table).bind(&check.output).fetch_one(&mut **tx).await.map_err(internal)?;
    let inputs = sources(tx, table, &check.output).await?;
    let lists_blanks = matches!(reason, Reason::Allowed | Reason::Empty | Reason::Required | Reason::MissingInput);
    let mut mapped = match site {
        CheckSite::Mapped { sources, .. } => sources.to_vec(),
        _ => Vec::new(),
    };
    if lists_blanks && let Some(Cell::Integer(id)) = row.get("id") {
        for lock in crate::tables_data::row_locks::list_row_locks(tx, schema, table, *id).await? {
            mapped.extend(crate::capabilities::registry().column_lock_inputs(tx, &lock).await?);
        }
    }
    let ids = inputs.iter().filter_map(|(id, _)| *id)
        .chain(mapped.iter().map(|source| source.source_table)).collect::<Vec<_>>();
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
        "SELECT c.id, t.id AS owner, l.linked_table_id AS linked_table, t.table_name,
                c.physical_name AS physical, c.display_name AS display, c.ordinal,
                c.field_type, c.hidden_from_forms, (p.mode = $3 AND NOT p.overridable) IS TRUE AS live_projection,
                p.overridable IS FALSE AS fixed_projection,
                EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = t.id AND s.target_column = c.physical_name) AS calculated
         FROM table_definition_columns c JOIN table_definitions t ON t.id = c.table_definition_id
         LEFT JOIN table_definition_link_projections p ON p.output_column_id = c.id
         LEFT JOIN table_definition_links l ON l.column_id = c.id
         WHERE t.id = ANY($1) AND (c.physical_name = ANY($2) OR c.id = ANY($4))
             AND c.child_link_column_id IS NULL
         ORDER BY t.id",
    )
    .bind(readable.iter().copied().collect::<Vec<_>>())
    .bind(inputs.iter().filter_map(|(_, name)| name.as_deref()).collect::<Vec<_>>())
    .bind(LinkMode::Lookup as i16)
    .bind(mapped.iter().map(|source| source.source_column).collect::<Vec<_>>())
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
    let reads_own_link = !can_read_record && inputs.iter().any(|(id, name)| {
        let (Some(id), Some(name)) = (id, name) else { return false };
        label(*id, name).is_some_and(|link| link.linked_table == Some(table))
    });
    let disclose = !reads_own_link && inputs.iter().all(|(id, name)| {
        let Some(id) = *id else { return false };
        readable.contains(&id) && name.as_deref().is_none_or(|name| label(id, name).is_some())
    });
    let field = label(table, &check.output);
    let hidden_check = field.is_none_or(|field| field.hidden_from_forms);
    let options = matches!(reason, Reason::Allowed | Reason::Empty);
    let output = field.filter(|_| (disclose || role.is_none()) && !(hidden_check && options));
    let description = description.as_deref().map(str::trim).filter(|s| disclose && !s.is_empty());
    let description_only = hidden_check && options && description.is_some();
    let message = if description_only {
        String::new()
    } else {
        let column = output.map(|field| field.display.clone())
            .unwrap_or_else(|| text_args("server-calculated-value", &[]));
        reason.message(&original, &owner, &column, disclose)
    };
    // The form and the file have no hidden check, so an import must not show its name and value.
    // A missing input or a failed formula reports other columns.
    let problem = if disclose && (!hidden_check || matches!(reason, Reason::MissingInput | Reason::Formula)) {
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
    let mut source_fields = BTreeMap::new();
    let mut has_source = false;
    let mut only_saved = true;
    let mut hidden = BTreeSet::new();
    let mut can_fill = false;
    // The person may not read everything the check needs, so somebody else has to help.
    let mut withheld = !disclose && role.is_some();
    let mut pending = Vec::new();
    if lists_blanks {
        pending.extend(check.inputs.iter().cloned().map(|input| (Vec::<Hop>::new(), input)));
    }
    let mut seen = BTreeSet::new();
    let mut nested = LinkedInputs::default();
    let stored = PhysicalRow::from_storage(Default::default());
    while let Some((mut path, input)) = pending.pop() {
        if !seen.insert((path.clone(), input.clone())) { continue; }
        let (key, next) = match &input {
            Input::SameRow(key) | Input::Presence(key) => (key, None),
            Input::LinkedRow { link_column, column } => (link_column, Some(column)),
        };
        let owner = path.last().map_or(table, |hop| hop.target);
        let Some(field) = label(owner, key) else { continue };
        // Use the effective row for the first link and the stored parent's
        // position for each subsequent link. A copy can have a pinned value.
        let value = match path.as_slice() {
            [] => row.get(key).cloned().unwrap_or(Cell::Empty),
            [hop] => linked.get(tx, owner, key, hop.row, hop.link_id, row, None).await?,
            [.., parent, hop] => nested.get(tx, owner, key, hop.row, hop.link_id, &stored, Some(parent.row)).await?,
        };
        if let Some(column) = next && let Some(id) = value.link_id() {
            let Some(target) = field.linked_table else { continue };
            if target == table && !can_read_record { continue; }
            let Some(source) = label(target, column) else { continue };
            if path.iter().any(|hop| hop.link_id == field.id && hop.row == id) { continue; }
            path.push(Hop {
                ordinal: field.ordinal, link: &field.display, table: &source.table_name,
                link_id: field.id, target, row: id,
            });
            pending.push((path, Input::SameRow(column.clone())));
            continue;
        }
        // An inherited requirement can fail before the intermediate results
        // on this row have been replaced.
        let stale = path.is_empty() && field.calculated && matches!(reason, Reason::MissingInput);
        if !blank(&value) && !stale { continue; }
        let origins = mapped.iter().filter(|input| path.is_empty() && input.target_column == field.id).collect::<Vec<_>>();
        if !origins.is_empty() {
            // Name where the value comes from. Do not offer the copy in place
            // of a source the person may not read.
            for origin in origins {
                has_source = true;
                only_saved &= origin.saved;
                let Some(source) = visible.values().find(|c| c.id == origin.source_column) else {
                    withheld |= role.is_some();
                    continue;
                };
                let entry = (source.ordinal, source.display.as_str());
                if source.hidden_from_forms { hidden.insert(entry); }
                can_fill |= !source.hidden_from_forms && !source.fixed_projection && !source.calculated;
                source_fields.entry(source.table_name.as_str()).or_insert_with(BTreeSet::new).insert(entry);
            }
            continue;
        }
        if field.calculated || field.live_projection {
            let source;
            let model = if owner == table { model } else {
                source = DerivedModel::load(tx, owner).await?;
                &source
            };
            let parent = model.columns.iter().find(|c| c.output == *key)
                .ok_or_else(|| internal("Missing derived input source"))?;
            pending.extend(parent.inputs.iter().cloned().map(|input| (path.clone(), input)));
            continue;
        }
        let entry = (field.ordinal, field.display.as_str());
        if field.hidden_from_forms { hidden.insert(entry); }
        can_fill |= !field.hidden_from_forms && !field.fixed_projection;
        empty.entry(path).or_insert_with(BTreeSet::new).insert(entry);
    }
    let source_open = description_only && has_source && only_saved && empty.is_empty();
    let mut details = Vec::new();
    for (source, fields) in source_fields {
        let columns = fields.into_iter().map(|(_, name)| name).collect::<Vec<_>>().join(", ");
        details.push(text_args("server-calculated-source", &[("source", source.to_owned()), ("columns", columns)]));
    }
    let mut highlight = Vec::new();
    for (path, fields) in empty {
        let fields = fields.into_iter().map(|(_, name)| name).collect::<Vec<_>>();
        let columns = fields.join(", ");
        let line = if path.is_empty() {
            if site == CheckSite::Current { highlight = fields; }
            text_args("server-calculated-local", &[("columns", columns)])
        } else {
            let source = path.iter().map(|hop| {
                if hop.link == hop.table { hop.link.to_owned() } else { format!("{} → {}", hop.link, hop.table) }
            }).collect::<Vec<_>>().join(" → ");
            text_args("server-calculated-linked", &[("source", source), ("columns", columns)])
        };
        details.push(line);
    }
    if hidden_check {
        if !can_fill && (withheld || !description_only) {
            details.push(text_args("server-calculated-hidden", &[]));
        }
    } else if withheld && !can_fill && hidden.is_empty() {
        details.push(text_args("server-calculated-administrator", &[]));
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
    if output.is_none() {
        args.push(("columnLabelKey", "server-calculated-value".into()));
    }
    let key = match site {
        CheckSite::Current => "server-calculated-check",
        CheckSite::Mapped { .. } if source_open => "server-calculated-check",
        CheckSite::Mapped { record: None, .. } => "server-calculated-new",
        CheckSite::Dependent(id) | CheckSite::Mapped { record: Some(id), .. } => {
            record_key(tx, role.as_deref(), table, id, &mut args).await?
        }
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

// A row the person is not saving can also be rejected by a module, an ordinary
// rule or a unique value.
pub(crate) async fn related(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    table: i64,
    owner: &str,
    site: CheckSite<'_>,
    original: Status,
) -> Status {
    let protected = common::grpc_error::protected_record(&original);
    let id = match site {
        CheckSite::Current if protected.is_none() => return original,
        CheckSite::Current => None,
        CheckSite::Mapped { record: None, .. } => None,
        CheckSite::Dependent(id) | CheckSite::Mapped { record: Some(id), .. } => Some(id),
    };
    // A calculated failure already names its record. The other reasons ask the
    // person to reload, review or confirm.
    let reason = original.metadata().get(ERROR_REASON_METADATA_KEY);
    if reason.is_some_and(|reason| reason != COMPUTED_VALUE_MISMATCH_REASON && protected.is_none())
        || (protected.is_some() && common::grpc_error::import_row_problem(&original).is_some())
        || !matches!(original.code(), Code::InvalidArgument | Code::FailedPrecondition | Code::AlreadyExists)
    {
        return original;
    }
    // The guard can have refused a ledger target or an owner further along the path.
    let current = table;
    let (table, owner, id) = if let Some(record) = &protected {
        let Ok(Some(target)) = crate::catalog::repo::tables::find_visible(
            &mut **tx, &record.profile_name, &record.table_name,
        ).await else { return restricted(original.code()) };
        (target.table_definition_id, record.table_name.as_str(), Some(record.id))
    } else {
        (table, owner, id)
    };
    let Ok(role) = sqlx::query_scalar::<_, String>("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_optional(&mut **tx).await else {
            return if protected.is_some() { restricted(original.code()) } else { original };
        };
    if protected.is_some() && role.is_none() && actor.is_some_and(|id| !id.is_nil()) {
        return restricted(original.code());
    }
    if let Some(record) = &protected {
        if let Some(role) = role.as_deref() {
            if !matches!(readable_table_definitions(&mut **tx, role, &[table]).await, Ok(ids) if ids.contains(&table)) {
                return restricted(original.code());
            }
            if !crate::tables_data::protection::visible_reason(tx, role, table, record.id).await.unwrap_or(false) {
                return common::grpc_error::with_protected_record(restricted(original.code()), record);
            }
        }
        if site == CheckSite::Current && table == current { return original; }
    }
    match named(tx, role.as_deref(), table, owner, id, &original).await {
        Ok(status) => status,
        Err(_) if protected.is_some() => restricted(original.code()),
        Err(_) => original,
    }
}

async fn named(
    tx: &mut Transaction<'_, Postgres>,
    role: Option<&str>,
    table: i64,
    owner: &str,
    id: Option<i64>,
    original: &Status,
) -> Result<Status, Status> {
    if let Some(role) = role && !readable_table_definitions(&mut **tx, role, &[table]).await?.contains(&table) {
        return Ok(restricted(original.code()));
    }
    let mut args = vec![("table", owner.to_owned()), ("detail1", original.message().to_owned()),
        ("text", String::new()), ("detail2", String::new())];
    let key = match id {
        Some(id) => record_key(tx, role, table, id, &mut args).await?,
        None => "server-calculated-new",
    };
    let problem = common::grpc_error::import_row_problem(original).unwrap_or_default();
    let status = failure(crate::i18n::status_args(original.code(), key, &args), problem);
    Ok(match common::grpc_error::protected_record(original) {
        Some(record) => common::grpc_error::with_protected_record(status, &record),
        None => status,
    })
}
