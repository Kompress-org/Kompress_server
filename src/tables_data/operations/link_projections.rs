use common::proto::komp_ac::table_definition::LinkedValueKind;
use common::field_type::FieldType;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
pub(crate) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use crate::column_types::temporal::{
    SqlxTemporalValue, TemporalType, add_null_for_sqlx, read_for_sqlx,
};
use sqlx::{Postgres, Row, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::column_types::storage::Storage;

#[derive(Debug)]
pub(crate) struct ProjectionWrite {
    pub(crate) kind: LinkedValueKind,
    target_row_id: Option<i64>,
    pub(crate) output_physical_name: String,
    pub(crate) storage: Storage,
    /// The source's value. Validation, scripts and import checks read this.
    pub(crate) cell: Cell,
    temporal_type: Option<TemporalType>,
    temporal_value: Option<SqlxTemporalValue>,
}

impl ProjectionWrite {
    pub(crate) fn add_to(&self, arguments: &mut sqlx::postgres::PgArguments) -> Result<(), Status> {
        match (self.temporal_type, &self.temporal_value) {
            (Some(_), Some(value)) => value.clone().add_to(arguments).map_err(crate::error::internal),
            (Some(kind), None) => add_null_for_sqlx(arguments, kind).map_err(crate::error::internal),
            (None, _) => super::cell_binding::add_stored(arguments, &self.cell, self.storage),
        }
    }
}

pub(crate) struct LinkWrites {
    pub(crate) versions: Vec<(String, Option<i64>)>,
    pub(crate) projections: Vec<ProjectionWrite>,
}

pub(crate) async fn refresh_calculated_link(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    model: &crate::table_script::derived::DerivedModel,
    output: &str,
    row: &mut PhysicalRow<Cell>,
    previous: Option<&PhysicalRow<Cell>>,
    accepted_versions: &HashMap<String, i64>,
    versions: &mut Vec<(String, Option<i64>)>,
    projections: &mut Vec<ProjectionWrite>,
) -> Result<(), Status> {
    if !model.is_calculated_link(table_id, output) {
        return Ok(());
    }
    let mut inputs = row.clone();
    for output in model.projection_outputs() {
        inputs.remove(output);
    }
    let writes = resolve_writes_with_versions(tx, table_id, &inputs, previous, accepted_versions).await?;
    merge_link_writes(writes, row, versions, projections);
    Ok(())
}

/// Replaces earlier writes of the same columns with the refreshed ones.
fn merge_link_writes(
    writes: LinkWrites,
    row: &mut PhysicalRow<Cell>,
    versions: &mut Vec<(String, Option<i64>)>,
    projections: &mut Vec<ProjectionWrite>,
) {
    for projection in writes.projections {
        row.insert(projection.output_physical_name.clone(), projection.cell.clone());
        projections.retain(|old| old.output_physical_name != projection.output_physical_name);
        projections.push(projection);
    }
    for (column, version) in writes.versions {
        versions.retain(|(old, _)| old != &column);
        versions.push((column, version));
    }
}

struct ProjectionMetadata {
    kind: LinkedValueKind,
    output_display: String,
    linked_table_id: Option<i64>,
    output_physical_name: String,
    source_physical_name: String,
    storage: Storage,
    field_type: FieldType,
    currency: Option<String>,
    source_display_name: String,
    temporal_type: Option<TemporalType>,
    source_version_column: Option<String>,
    output_version_column: Option<String>,
}


struct LinkMetadata {
    kind: LinkedValueKind,
    display_name: String,
    physical_name: String,
    version_column: String,
    target_table: String,
    target_table_id: i64,
    projections: Vec<ProjectionMetadata>,
}

pub(crate) async fn reject_user_writes(
    pool: &sqlx::PgPool,
    table_definition_id: i64,
    data: &PhysicalRow<Cell>,
) -> Result<(), Status> {
    let supplied = data.keys().map(String::as_str).collect::<Vec<_>>();
    let output = sqlx::query_scalar::<_, String>(
        r#"SELECT output.display_name FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           WHERE output.table_definition_id = $1 AND output.physical_name = ANY($2) LIMIT 1"#,
    )
    .bind(table_definition_id)
    .bind(supplied)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to inspect linked value writes: {error}"))
    })?;
    if let Some(output) = output {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4cd5edf2259e",
            &[("v0", format!("{}", output))],
        ));
    }
    Ok(())
}

pub(crate) async fn resolve_writes(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &PhysicalRow<Cell>,
    current_values: Option<&PhysicalRow<Cell>>,
) -> Result<LinkWrites, Status> {
    resolve_writes_with_versions(
        tx,
        table_definition_id,
        data,
        current_values,
        &HashMap::new(),
    )
    .await
}

/// Takes the version each link value was selected at, leaving the bare link.
pub(crate) fn extract_accepted_versions(
    data: &mut PhysicalRow<Cell>,
    columns: &[crate::table_definition::models::ColumnDeclaration],
) -> Result<HashMap<String, i64>, Status> {
    let mut accepted = HashMap::new();
    for column in columns {
        if column.field_type.link_target().is_none() {
            continue;
        }
        if let Some(Cell::Link { version, .. }) = data.get_mut(&column.name)
            && let Some(selected) = version.take()
        {
            accepted.insert(column.name.clone(), selected);
        }
    }
    Ok(accepted)
}

pub(crate) async fn resolve_writes_with_versions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &PhysicalRow<Cell>,
    current_values: Option<&PhysicalRow<Cell>>,
    accepted_versions: &HashMap<String, i64>,
) -> Result<LinkWrites, Status> {
    let links = load_links(tx, table_definition_id).await?;
    if links.is_empty() {
        return Ok(LinkWrites {
            versions: Vec::new(),
            projections: Vec::new(),
        });
    }
    if let Some(output) = links
        .iter()
        .flat_map(|link| link.projections.iter())
        .find(|projection| data.contains_key(&projection.output_physical_name))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-4cd5edf2259e",
            &[("v0", format!("{}", output.output_display))],
        ));
    }

    let mut versions = HashMap::new();
    let mut projection_writes = Vec::new();
    let mut effective_data = data.clone();
    let mut inherited_versions = HashMap::<String, Option<i64>>::new();
    let mut pending = links;
    while let Some(index) = pending
        .iter()
        .position(|link| effective_data.contains_key(&link.physical_name))
    {
        let link = pending.remove(index);
        let value = &effective_data[&link.physical_name];
        let target_row_id = link_row_id(value, &link.display_name)?;
        let unchanged = target_row_id.is_some_and(|id| {
            current_values
                .and_then(|values| values.get(&link.physical_name))
                .and_then(Cell::link_id)
                == Some(id)
        });
        if unchanged
            && !accepted_versions.contains_key(&link.physical_name)
            && !inherited_versions.contains_key(&link.physical_name)
        {
            continue;
        }

        let target_version = match target_row_id {
            Some(row_id) => {
                let source =
                    crate::catalog::shared::table_source::load(&mut **tx, link.target_table_id)
                        .await?;
                let history = source.history()
                    == crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions;
                let inherited = inherited_versions
                    .get(&link.physical_name)
                    .copied()
                    .flatten();
                if !history && inherited.is_some_and(|version| version != 1) {
                    return Err(crate::i18n::status(
                        tonic::Code::NotFound,
                        "server-b50bea491765",
                    ));
                }
                if inherited_versions.contains_key(&link.physical_name) && inherited.is_none() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-4550169bbb78",
                        &[("v0", format!("{}", link.display_name))],
                    ));
                }
                let source_value = |column: &str| {
                    let cast = if source.storage.as_ref().is_some_and(|storage| {
                        storage.columns.iter().any(|spec| {
                            spec.physical_name == column && spec.column_type.text_representation()
                        })
                    }) {
                        "::TEXT"
                    } else {
                        ""
                    };
                    let column = quote(column);
                    if inherited.is_some() && history {
                        format!(
                            "CASE WHEN source_row.version = $2 THEN source_row.{column} ELSE archived_row.{column}{cast} END"
                        )
                    } else {
                        format!("source_row.{column}")
                    }
                };
                let selections = link
                    .projections
                    .iter()
                    .enumerate()
                    .flat_map(|(index, projection)| {
                        let source_expression = source_value(&projection.source_physical_name);
                        let expression = format!(
                            "({source_expression}){}",
                            crate::catalog::shared::cell::read_cast(&projection.field_type)
                        );
                        let mut selections = vec![format!(
                            "{expression} AS {}",
                            quote(&format!("projection_{index}"))
                        )];
                        if let Some(version) = &projection.source_version_column {
                            selections.push(format!(
                                "{} AS {}",
                                source_value(version),
                                quote(&format!("projection_version_{index}"))
                            ));
                        }
                        selections
                    })
                    .collect::<Vec<_>>();
                let projection_clause = (!selections.is_empty())
                    .then(|| format!(", {}", selections.join(", ")))
                    .unwrap_or_default();
                let lock = if link.projections.is_empty()
                    && !accepted_versions.contains_key(&link.physical_name)
                {
                    "FOR KEY SHARE"
                } else {
                    "FOR SHARE"
                };
                let qualified = source.read_sql();
                let physical = source.physical_relation();
                let sql = if inherited.is_some() && history {
                    format!(
                        "SELECT $2::BIGINT AS version{projection_clause} FROM {qualified} source_row \
                        LEFT JOIN table_row_archives archive_row ON archive_row.table_definition_id = {} \
                        AND archive_row.source_row_id = source_row.id AND archive_row.version_number = $2 \
                        LEFT JOIN LATERAL jsonb_populate_record(NULL::{physical}, archive_row.snapshot) archived_row \
                        ON archive_row.id IS NOT NULL WHERE source_row.id = $1 \
                        AND (source_row.version = $2 OR archive_row.id IS NOT NULL) {lock} OF source_row",
                        link.target_table_id
                    )
                } else {
                    format!(
                        "SELECT source_row.version{projection_clause} FROM {qualified} source_row \
                        WHERE source_row.id = $1 AND source_row.deleted = FALSE {lock} OF source_row"
                    )
                };
                let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id);
                if let Some(version) = inherited.filter(|_| history) {
                    query = query.bind(version);
                }
                let row = query
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!("Failed to load linked row values: {error}"))
                    })?
                    .ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-3d3732f04ebb",
                            &[("v0", format!("{}", link.display_name))],
                        )
                    })?;
                let version: i64 = row.try_get("version").map_err(row_error)?;
                if accepted_versions
                    .get(&link.physical_name)
                    .is_some_and(|expected| *expected != version)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-3dca6f49fc22",
                        &[("v0", format!("{}", link.display_name))],
                    ));
                }
                for (index, mut projection) in link.projections.into_iter().enumerate() {
                    if let Some(output_version) = projection.output_version_column.take() {
                        let version = row
                            .try_get(format!("projection_version_{index}").as_str())
                            .map_err(row_error)?;
                        if projection.kind == LinkedValueKind::Copied {
                            versions.insert(output_version, version);
                        }
                        inherited_versions.insert(projection.output_physical_name.clone(), version);
                    }
                    let alias = format!("projection_{index}");
                    let temporal_value = projection
                        .temporal_type
                        .map(|kind| read_for_sqlx(&row, &alias, kind))
                        .transpose()?
                        .flatten();
                    let cell = Cell::read(
                        &row,
                        &alias,
                        &projection.field_type,
                        projection.currency.as_deref(),
                    )?;
                    effective_data.insert(projection.output_physical_name.clone(), cell.clone());
                    projection_writes.push(ProjectionWrite {
                        kind: projection.kind,
                        target_row_id: Some(row_id),
                        output_physical_name: projection.output_physical_name,
                        storage: projection.storage,
                        cell,
                        temporal_type: projection.temporal_type,
                        temporal_value,
                    });
                }
                Some(version)
            }
            None => {
                projection_writes.extend(link.projections.into_iter().map(|projection| {
                    if let Some(output_version) = projection.output_version_column {
                        if projection.kind == LinkedValueKind::Copied {
                            versions.insert(output_version, None);
                        }
                        inherited_versions.insert(projection.output_physical_name.clone(), None);
                    }
                    effective_data.insert(projection.output_physical_name.clone(), Cell::Empty);
                    ProjectionWrite {
                        kind: projection.kind,
                        target_row_id: None,
                        output_physical_name: projection.output_physical_name,
                        storage: projection.storage,
                        cell: Cell::Empty,
                        temporal_type: projection.temporal_type,
                        temporal_value: None,
                    }
                }));
                None
            }
        };
        if link.kind == LinkedValueKind::Copied {
            versions.insert(link.version_column, target_version);
        }
    }

    Ok(LinkWrites {
        versions: versions.into_iter().collect(),
        projections: projection_writes,
    })
}

/// Removes linked-projection values supplied by an import after checking that
/// each exactly matches the text of the value the selected target row would
/// project; money is compared padded, so `10.5` matches `10.50` EUR. Ordinary writes never call this function and continue to
/// reject projection columns as read-only.
pub(crate) struct ImportAssertions(Vec<(ProjectionMetadata, Cell, String, String, i64)>);

pub(crate) async fn take_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &mut PhysicalRow<Cell>,
) -> Result<ImportAssertions, Status> {
    let links = load_links(tx, table_definition_id).await?;
    let mut asserted = Vec::new();
    for link in links {
        for projection in link.projections {
            if let Some(value) = data.remove(&projection.output_physical_name) {
                asserted.push((
                    projection,
                    value,
                    link.target_table.clone(),
                    link.display_name.clone(),
                    link.target_table_id,
                ));
            }
        }
    }
    Ok(ImportAssertions(asserted))
}

pub(crate) async fn verify_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    projections: &[ProjectionWrite],
    assertions: ImportAssertions,
) -> Result<(), Status> {
    let ImportAssertions(asserted) = assertions;
    if asserted.is_empty() {
        return Ok(());
    }
    let expected = projections.iter()
        .map(|projection| (projection.output_physical_name.clone(), (projection.cell.clone(), projection.target_row_id)))
        .collect::<HashMap<_, _>>();
    for (projection, supplied, target_table, link_display, target_id) in asserted {
        let args = &[("column", projection.output_display.clone()), ("link", link_display.clone())];
        let Some((expected_cell, target_row_id)) = expected.get(&projection.output_physical_name) else {
            let status = crate::i18n::status_args(tonic::Code::InvalidArgument,
                "server-template-93c20c8fcc07", &[("v0", link_display.clone())]);
            return Err(common::grpc_error::with_import_row_problem(status,
                &common::proto::komp_ac::tables_data::ImportRowProblem {
                    title: crate::i18n::text_args("server-import-projection-no-link", &[]),
                    column: projection.output_display.clone(),
                    received: Some(supplied.to_string()),
                    database: String::new(),
                    help: crate::i18n::text_args("server-import-projection-no-link-help", args),
                    ..Default::default()
                }));
        };
        let expected = projection_text(expected_cell);
        let supplied = projection_text(&supplied);
        // A copied link reads as the linked row's display value everywhere a
        // user sees it, so an import may name the row by it, as a link column can.
        let names_linked_row = match (expected_cell, projection.linked_table_id, &supplied) {
            (Cell::Link { id, .. }, Some(table_id), Some(text)) => {
                *text == super::link_display::row_label(tx, table_id, *id).await?
            }
            _ => false,
        };
        if supplied != expected && !names_linked_row {
            let expected_display = match (expected_cell, projection.linked_table_id) {
                (Cell::Link { id, .. }, Some(table_id)) => super::link_display::row_label(tx, table_id, *id).await?,
                (Cell::Money(money), _) => format!("{} {}", common::iso_money::money_text(money), money.currency().iso_alpha_code),
                _ => expected.clone().unwrap_or_default(),
            };
            let database_value = match expected {
                Some(_) => format!("\"{expected_display}\""),
                None => crate::i18n::text_args("server-import-empty-value", &[]),
            };
            let status = crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8e201d28eb67",
                &[
                    ("v0", projection.output_display.clone()),
                    ("v1", target_table.clone()),
                    ("v2", projection.source_display_name.clone()),
                    ("v3", link_display.clone()),
                    ("v4", expected_display.clone()),
                    ("v5", supplied.clone().unwrap_or_default()),
                ],
            );
            let database_row = match *target_row_id {
                Some(id) => Some(super::link_display::row_reference(tx, target_id, id, &projection.source_display_name).await?),
                None => None,
            };
            // Where the value is copied from, named the way `:id` opens a row.
            let database_source = match &database_row {
                Some(row) => crate::i18n::text_args(
                    if row.label.is_empty() { "server-import-row-source-unlabelled" } else { "server-import-row-source" },
                    &[
                        ("table", row.table.clone()), ("id", row.row_id.to_string()), ("label", row.label.clone()),
                        ("column", projection.source_display_name.clone()), ("link", link_display.clone()),
                    ],
                ),
                None => crate::i18n::text_args("server-import-projection-link-empty", args),
            };
            let help = if database_row.is_some() { "server-import-projection-help" } else { "server-import-projection-link-empty-help" };
            return Err(common::grpc_error::with_import_row_problem(status,
                &common::proto::komp_ac::tables_data::ImportRowProblem {
                    title: crate::i18n::text_args("server-import-projection-mismatch", &[]),
                    column: projection.output_display.clone(),
                    received: Some(supplied.unwrap_or_default()),
                    database: crate::i18n::text_args("server-import-projection-database", &[
                        ("column", projection.output_display.clone()), ("value", database_value),
                    ]),
                    help: crate::i18n::text_args(help, args),
                    database_row,
                    database_source,
                    ..Default::default()
                }));
        }
    }
    Ok(())
}

async fn load_links(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
) -> Result<Vec<LinkMetadata>, Status> {
    let rows = sqlx::query(
        r#"SELECT link.column_id, link.version_column_name, projection.kind,
                  COALESCE(link_projection.kind, 0) AS link_kind,
                  link_column.physical_name AS link_name, link_column.display_name AS link_display_name,
                  target.table_name AS target_table, target.id AS target_table_id,
                  output.display_name AS output_display,
                  output.physical_name AS output_physical,
                  output.field_type AS output_field_type, output.currency AS output_currency,
                  source_column.physical_name AS source_physical,
                  source_column.display_name AS source_display,
                  source_link.version_column_name AS source_version_column,
                  source_link.linked_table_id AS source_linked_table_id,
                  output_link.version_column_name AS output_version_column
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           LEFT JOIN table_definition_link_projections link_projection ON link_projection.output_column_id = link.column_id
           LEFT JOIN table_definition_link_projections projection
             ON projection.link_column_id = link.column_id
           LEFT JOIN table_definition_columns output
             ON output.id = projection.output_column_id
           LEFT JOIN table_definition_columns source_column
             ON source_column.id = projection.source_column_id
           LEFT JOIN table_definition_links source_link ON source_link.column_id = source_column.id
           LEFT JOIN table_definition_links output_link ON output_link.column_id = output.id
           WHERE link.source_table_id = $1
           ORDER BY link.column_id, output.ordinal"#,
    )
    .bind(table_definition_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to load link and projection definitions: {error}"
    )))?;

    let mut links = Vec::<LinkMetadata>::new();
    let mut current_link_id = None;
    for row in rows {
        let link_id: i64 = row.try_get("column_id").map_err(row_error)?;
        if current_link_id != Some(link_id) {
            links.push(LinkMetadata {
                kind: LinkedValueKind::try_from(row.try_get::<i32, _>("link_kind").map_err(row_error)?)
                    .map_err(crate::error::internal)?,
                physical_name: row.try_get("link_name").map_err(row_error)?,
                display_name: row.try_get("link_display_name").map_err(row_error)?,
                version_column: row.try_get("version_column_name").map_err(row_error)?,
                target_table: row.try_get("target_table").map_err(row_error)?,
                target_table_id: row.try_get("target_table_id").map_err(row_error)?,
                projections: Vec::new(),
            });
            current_link_id = Some(link_id);
        }
        let output_display: Option<String> = row.try_get("output_display").map_err(row_error)?;
        if output_display.is_some() {
            let field_type = crate::table_definition::models::read_field_type(&row, "output_field_type").map_err(row_error)?;
            links
                .last_mut()
                .expect("link was just inserted")
                .projections
                .push(ProjectionMetadata {
                    kind: LinkedValueKind::try_from(row.try_get::<i32, _>("kind").map_err(row_error)?)
                        .map_err(crate::error::internal)?,
                    output_display: row.try_get("output_display").map_err(row_error)?,
                    linked_table_id: row.try_get("source_linked_table_id").map_err(row_error)?,
                    output_physical_name: row.try_get("output_physical").map_err(row_error)?,
                    source_physical_name: row.try_get("source_physical").map_err(row_error)?,
                    storage: Storage::of(&field_type).ok_or_else(|| crate::error::internal("Projection has a compound field type"))?,
                    temporal_type: TemporalType::try_from(&field_type).ok(),
                    currency: row.try_get("output_currency").map_err(row_error)?,
                    field_type,
                    source_display_name: row.try_get("source_display").map_err(row_error)?,
                    source_version_column: row
                        .try_get("source_version_column")
                        .map_err(row_error)?,
                    output_version_column: row
                        .try_get("output_version_column")
                        .map_err(row_error)?,
                });
        }
    }
    Ok(links)
}

/// A projected value as an import compares it: money padded to its currency.
fn projection_text(value: &Cell) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

/// The row a link value points at; `None` clears the link.
pub(crate) fn link_row_id(value: &Cell, column: &str) -> Result<Option<i64>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    value.link_id().map(Some).ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-a6d843413672",
            &[("v0", format!("{}", column))],
        )
    })
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid link projection metadata: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_types::temporal::{InstantText, read_temporal_text};

    fn projection(output: &str, cell: Cell) -> ProjectionWrite {
        ProjectionWrite {
            kind: LinkedValueKind::Copied,
            target_row_id: None,
            output_physical_name: output.into(),
            storage: Storage::Text,
            cell,
            temporal_type: None,
            temporal_value: None,
        }
    }

    #[test]
    fn refreshed_link_writes_replace_earlier_writes_of_the_same_columns() {
        let mut row = PhysicalRow::from_storage(HashMap::from([
            ("name".to_owned(), Cell::Text("old".into())),
        ]));
        let mut versions = vec![("customer_version".to_owned(), Some(1)), ("other_version".to_owned(), Some(7))];
        let mut projections = vec![projection("name", Cell::Text("old".into())), projection("city", Cell::Text("kept".into()))];
        let writes = LinkWrites {
            versions: vec![("customer_version".to_owned(), Some(2))],
            projections: vec![projection("name", Cell::Text("new".into()))],
        };
        merge_link_writes(writes, &mut row, &mut versions, &mut projections);
        assert_eq!(row.get("name"), Some(&Cell::Text("new".into())));
        assert_eq!(versions, vec![("other_version".to_owned(), Some(7)), ("customer_version".to_owned(), Some(2))]);
        let cells = projections.iter().map(|write| (write.output_physical_name.as_str(), &write.cell)).collect::<Vec<_>>();
        assert_eq!(cells, vec![("city", &Cell::Text("kept".into())), ("name", &Cell::Text("new".into()))]);
    }

    #[test]
    fn an_accepted_version_is_taken_from_the_link_once() {
        let columns = vec![crate::table_definition::models::ColumnDeclaration::new(
            "1", FieldType::Link("customers".into()),
        )];
        let mut data = PhysicalRow::from_storage(HashMap::from([(
            "1".into(),
            Cell::Link {
                id: i64::MAX,
                version: Some(2),
            },
        )]));
        let accepted = extract_accepted_versions(&mut data, &columns).unwrap();
        assert_eq!(accepted["1"], 2);
        assert_eq!(link_row_id(&data["1"], "1").unwrap(), Some(i64::MAX));
        assert!(
            extract_accepted_versions(&mut data, &columns)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn only_an_empty_value_clears_a_link_and_other_kinds_are_rejected() {
        assert_eq!(link_row_id(&Cell::Empty, "customer").unwrap(), None);
        assert_eq!(
            link_row_id(&Cell::Text(String::new()), "customer").unwrap(),
            None
        );
        for value in [Cell::Text("42".into()), Cell::Integer(42), Cell::Boolean(true)] {
            assert!(
                link_row_id(&value, "customer").is_err(),
                "unexpectedly accepted {value:?}"
            );
        }
    }

    #[sqlx::test(migrations = false)]
    async fn temporal_projections_ignore_database_display_settings(pool: sqlx::PgPool) {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL DateStyle TO 'SQL, DMY'")
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("SET LOCAL TIME ZONE 'Pacific/Honolulu'")
            .execute(&mut *tx)
            .await
            .unwrap();
        let original: jiff::Timestamp = "2026-03-29T03:30:00.123456+02:00".parse().unwrap();
        let calendar_date: jiff::civil::Date = "2024-02-29".parse().unwrap();
        let row = sqlx::query(
            "SELECT $1::DATE AS day, $2::TIMESTAMPTZ AS moment, NULL::TIMESTAMPTZ AS missing",
        )
        .bind(jiff_sqlx::Date::from(calendar_date))
        .bind(jiff_sqlx::Timestamp::from(original))
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        let mut arguments = sqlx::postgres::PgArguments::default();
        for (name, kind) in [
            ("day", FieldType::Date),
            ("moment", FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap())),
            ("missing", FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap())),
        ] {
            let temporal_type = TemporalType::try_from(&kind).unwrap();
            let temporal_value = read_for_sqlx(&row, name, temporal_type).unwrap();
            let cell = match &temporal_value {
                Some(_) => Cell::Temporal(
                    read_temporal_text(&row, name, temporal_type, InstantText::Canonical).unwrap(),
                ),
                None => Cell::Empty,
            };
            ProjectionWrite {
                kind: LinkedValueKind::Copied,
                target_row_id: None,
                output_physical_name: name.into(),
                storage: Storage::of(&kind).unwrap(),
                cell,
                temporal_type: Some(temporal_type),
                temporal_value,
            }
            .add_to(&mut arguments)
            .unwrap();
        }
        let copied = sqlx::query_with(
            "SELECT $1::DATE AS day, $2::TIMESTAMPTZ AS moment, $3::TIMESTAMPTZ AS missing",
            arguments,
        )
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(
            copied.get::<jiff_sqlx::Date, _>("day").to_jiff(),
            calendar_date
        );
        assert_eq!(
            copied.get::<jiff_sqlx::Timestamp, _>("moment").to_jiff(),
            original
        );
        assert!(
            copied
                .get::<Option<jiff_sqlx::Timestamp>, _>("missing")
                .is_none()
        );
    }
}
