use common::field_type::FieldType;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
pub(crate) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

#[derive(Debug)]
pub(crate) struct ProjectionWrite {
    pub(super) target_row_id: Option<i64>,
    pub(crate) output_physical_name: String,
    /// The source's value. Validation, scripts and import checks read this.
    pub(crate) cell: Cell,
    /// Stored in a nullable column the row may override.
    pub(super) overridable: bool,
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
    accepted_revisions: &HashMap<String, i64>,
    versions: &mut Vec<(String, Option<i64>)>,
    projections: &mut Vec<ProjectionWrite>,
    manual_copies: &HashSet<String>,
) -> Result<(), Status> {
    if !model.is_calculated_link(table_id, output) {
        return Ok(());
    }
    let mut inputs = row.clone();
    for output in model.projection_outputs() {
        inputs.remove(output);
    }
    let writes = resolve_writes_with_versions(tx, table_id, &inputs, previous, accepted_revisions).await?;
    merge_link_writes(writes, row, versions, projections, manual_copies);
    Ok(())
}

/// Replaces earlier writes of the same columns with the refreshed ones.
fn merge_link_writes(
    writes: LinkWrites,
    row: &mut PhysicalRow<Cell>,
    versions: &mut Vec<(String, Option<i64>)>,
    projections: &mut Vec<ProjectionWrite>,
    manual_copies: &HashSet<String>,
) {
    for projection in writes.projections {
        // Refresh the backing source without overwriting a pinned value in
        // the calculation context read by downstream scripts and postings.
        if !manual_copies.contains(&projection.output_physical_name) {
            row.insert(projection.output_physical_name.clone(), projection.cell.clone());
        }
        projections.retain(|old| old.output_physical_name != projection.output_physical_name);
        projections.push(projection);
    }
    for (column, version) in writes.versions {
        versions.retain(|(old, _)| old != &column);
        versions.push((column, version));
    }
}

struct ProjectionMetadata {
    output_display: String,
    mode: common::proto::kompress::table_definition::LinkMode,
    linked_table_id: Option<i64>,
    output_physical_name: String,
    source_physical_name: String,
    field_type: FieldType,
    currency: Option<String>,
    row_currency: common::row_currency::RowCurrency,
    source_display_name: String,
    source_version_column: Option<String>,
    output_version_column: Option<String>,
    overridable: bool,
}


struct LinkMetadata {
    virtual_value: bool,
    display_name: String,
    physical_name: String,
    version_column: String,
    target_table: String,
    target_table_id: i64,
    projections: Vec<ProjectionMetadata>,
}

pub(crate) async fn reject_user_writes(
    pool: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
    data: &PhysicalRow<Cell>,
) -> Result<(), Status> {
    let supplied = data.keys().map(String::as_str).collect::<Vec<_>>();
    let output = sqlx::query_scalar!(
        r#"SELECT output.display_name FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           WHERE output.table_definition_id = $1 AND output.physical_name = ANY($2::text[])
             AND NOT projection.overridable LIMIT 1"#,
        table_definition_id,
        supplied.as_slice() as &[&str],
    )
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

/// Takes the revision each link value was selected at, leaving the bare link.
pub(crate) fn extract_accepted_revisions(
    data: &mut PhysicalRow<Cell>,
    columns: &[crate::table_definition::models::ColumnDeclaration],
) -> Result<HashMap<String, i64>, Status> {
    let mut accepted = HashMap::new();
    for column in columns {
        if column.field_type.link_target().is_none() {
            continue;
        }
        if let Some(Cell::Link { revision, .. }) = data.get_mut(&column.name)
            && let Some(selected) = revision.take()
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
    accepted_revisions: &HashMap<String, i64>,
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
        .find(|projection| !projection.overridable && data.contains_key(&projection.output_physical_name))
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
            && !accepted_revisions.contains_key(&link.physical_name)
            && !inherited_versions.contains_key(&link.physical_name)
        {
            continue;
        }

        let target_version = match target_row_id {
            Some(row_id) => {
                let source =
                    crate::catalog::shared::table_source::load(&mut **tx, link.target_table_id)
                        .await?;
                if !unchanged && source.has_retirement_columns() {
                    // `retire_record` locks the target `FOR UPDATE` in `open_row`, which conflicts
                    // with `FOR KEY SHARE`, while keeping `FOR KEY SHARE` compatible with
                    // `FOR NO KEY UPDATE` used by concurrent ledger target updates.
                    let retired: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT retired_at IS NOT NULL FROM {} WHERE id = $1 AND {} FOR KEY SHARE",
                        source.physical_relation(),
                        source.scope_predicate(),
                    )))
                    .bind(row_id)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(crate::error::internal)?;
                    if retired == Some(true) {
                        return Err(crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-lifecycle-retired-link",
                            &[("v0", link.display_name.clone())],
                        ));
                    }
                    if retired == Some(false) {
                        crate::tables_data::row_locks::guard_reference_owners(
                            tx, &source, link.target_table_id, row_id,
                        ).await?;
                    }
                }
                let position = if link.virtual_value {
                    super::link_positions::projected_position(
                        tx, table_definition_id, &link.physical_name, &effective_data, false,
                    ).await?.filter(|pin| pin.id == row_id && pin.table == link.target_table_id)
                } else {
                    None
                };
                let inherited = position.as_ref().map(|pin| pin.revision).or_else(|| inherited_versions
                    .get(&link.physical_name)
                    .copied()
                    .flatten());
                if inherited_versions.contains_key(&link.physical_name) && inherited.is_none() {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-4550169bbb78",
                        &[("v0", format!("{}", link.display_name))],
                    ));
                }
                let source_value = |column: &str| format!("source_row.{}", quote(column));
                let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(
                    &mut **tx, link.target_table_id, &[],
                ).await.map_err(crate::error::internal)?;
                let currency_sources = crate::column_types::row_currency::CurrencySources::load(
                    &mut **tx, link.target_table_id, &mappings,
                ).await?;
                let source_alias = "source_row.";
                let selections = link
                    .projections
                    .iter()
                    .enumerate()
                    .map(|(index, projection)| -> Result<Vec<String>, Status> {
                        let currency = crate::column_types::row_currency::currency_sql(
                            &projection.row_currency, source_alias, &currency_sources,
                        )?;
                        let source_expression = if projection.field_type == FieldType::Currency && projection.row_currency.is_row_money() {
                            currency.clone().ok_or_else(|| crate::error::internal("Linked money has no currency"))?
                        } else { source_value(&projection.source_physical_name) };
                        let expression = format!(
                            "({source_expression}){}",
                            crate::catalog::shared::cell::read_cast(&projection.field_type)
                        );
                        let mut selections = vec![format!(
                            "{expression} AS {}",
                            quote(&format!("projection_{index}"))
                        )];
                        if projection.field_type.is_money() && let Some(currency) = currency {
                            selections.push(format!("{currency} AS {}", quote(&format!("projection_currency_{index}"))));
                        }
                        if let Some(version) = &projection.source_version_column {
                            selections.push(format!(
                                "{} AS {}",
                                source_value(version),
                                quote(&format!("projection_version_{index}"))
                            ));
                        }
                        Ok(selections)
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter().flatten().collect::<Vec<_>>();
                let projection_clause = (!selections.is_empty())
                    .then(|| format!(", {}", selections.join(", ")))
                    .unwrap_or_default();
                let lock = if link.projections.is_empty()
                    && !accepted_revisions.contains_key(&link.physical_name)
                {
                    "FOR KEY SHARE"
                } else {
                    "FOR SHARE"
                };
                let qualified = source.read_sql();
                let sql = format!(
                    "SELECT source_row.row_revision{projection_clause} FROM {qualified} source_row \
                     WHERE source_row.id = $1 AND (NOT source_row.deleted OR $2) {lock} OF source_row"
                );
                let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id).bind(position.is_some())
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
                let version: i64 = match &position {
                    Some(pin) => pin.revision,
                    None => row.try_get("row_revision").map_err(row_error)?,
                };
                crate::documents::tables::require_issued_link(tx, &source, row_id).await?;
                if accepted_revisions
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
                    let pin = position.as_ref().filter(|_| projection.mode
                        == common::proto::kompress::table_definition::LinkMode::Copied);
                    if projection.output_version_column.take().is_some() {
                        let version = if let Some(pin) = pin {
                            projection.source_version_column.as_ref().and_then(|key| pin.links.get(key))
                                .map(|child| child.revision)
                        } else {
                            row.try_get(format!("projection_version_{index}").as_str()).map_err(row_error)?
                        };
                        inherited_versions.insert(projection.output_physical_name.clone(), version);
                    }
                    let alias = format!("projection_{index}");
                    let currency = if projection.field_type.is_money() && projection.row_currency.is_row_money() {
                        row.try_get::<Option<String>, _>(format!("projection_currency_{index}").as_str()).map_err(row_error)?
                    } else { projection.currency.clone() };
                    let name = &projection.source_physical_name;
                    let cell = if let Some(captured) = pin.and_then(|pin| pin.cells.get(name)) {
                        if projection.field_type == FieldType::Currency && projection.row_currency.is_row_money() {
                            captured.currency().map_or(Cell::Empty, |code| Cell::Text(code.to_owned()))
                        } else {
                            let column = mappings.iter().find(|c| c.physical_name == *name)
                                .ok_or_else(|| crate::error::data_loss("Missing copied input column"))?;
                            captured.read(column)?
                        }
                    } else if pin.is_some() {
                        Cell::Empty
                    } else {
                        Cell::read(&row, &alias, &projection.field_type, currency.as_deref())?
                    };
                    effective_data.insert(projection.output_physical_name.clone(), cell.clone());
                    projection_writes.push(ProjectionWrite {
                        target_row_id: Some(row_id),
                        output_physical_name: projection.output_physical_name,
                        cell,
                        overridable: projection.overridable,
                    });
                }
                Some(version)
            }
            None => {
                projection_writes.extend(link.projections.into_iter().map(|projection| {
                    if projection.output_version_column.is_some() {
                        inherited_versions.insert(projection.output_physical_name.clone(), None);
                    }
                    effective_data.insert(projection.output_physical_name.clone(), Cell::Empty);
                    ProjectionWrite {
                        target_row_id: None,
                        output_physical_name: projection.output_physical_name,
                        cell: Cell::Empty,
                        overridable: projection.overridable,
                    }
                }));
                None
            }
        };
        if !link.virtual_value {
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
/// reject projection columns as read-only. An overridable value stays in the
/// row and is written as any write writes it.
pub(crate) struct ImportAssertions(Vec<(ProjectionMetadata, Cell, String, String, i64)>);

pub(crate) async fn take_import_assertions(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    data: &mut PhysicalRow<Cell>,
) -> Result<ImportAssertions, Status> {
    let links = load_links(tx, table_definition_id).await?;
    let mut asserted = Vec::new();
    for link in links {
        for projection in link.projections.into_iter().filter(|projection| !projection.overridable) {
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
                &common::proto::kompress::tables_data::ImportRowProblem {
                    title: crate::i18n::text_args("server-import-projection-no-link", &[]),
                    column: projection.output_display.clone(),
                    received: Some(supplied.to_string()),
                    database: String::new(),
                    help: crate::i18n::text_args("server-import-projection-no-link-help", args),
                    ..Default::default()
                }));
        };
        let expected = projection_text(&crate::catalog::shared::option_aliases::public_program_cell(
            &projection.field_type, expected_cell,
        ));
        let supplied = projection_text(&supplied);
        // A copied link reads as the linked row's display value everywhere a
        // user sees it, so an import may name the row by it, as a link column can.
        let names_linked_row = match (expected_cell, projection.linked_table_id, &supplied) {
            (Cell::Link { id, .. }, Some(table_id), Some(text)) => {
                *text == crate::catalog::shared::link_paths::row_label(tx, table_id, *id).await?
            }
            _ => false,
        };
        if supplied != expected && !names_linked_row {
            let expected_display = match (expected_cell, projection.linked_table_id) {
                (Cell::Link { id, .. }, Some(table_id)) => crate::catalog::shared::link_paths::row_label(tx, table_id, *id).await?,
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
                Some(id) => Some(crate::catalog::shared::link_paths::row_reference(tx, target_id, id, &projection.source_display_name).await?),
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
                &common::proto::kompress::tables_data::ImportRowProblem {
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
    let rows = sqlx::query!(
        r#"SELECT link.column_id, link.version_column_name,
                  (link_projection.output_column_id IS NOT NULL) AS "virtual_value!",
                  link_column.physical_name AS link_name, link_column.display_name AS link_display_name,
                  target.table_name AS target_table, target.id AS target_table_id,
                  output.display_name AS "output_display?",
                  output.physical_name AS "output_physical?",
                  output.field_type AS "output_field_type?", output.currency AS "output_currency?",
                  source_column.physical_name AS "source_physical?",
                  source_column.display_name AS "source_display?",
                  source_column.currency_column AS "currency_column?", source_column.currency_fill AS "currency_fill?",
                  source_column.currency_source_link AS "currency_source_link?", source_column.currency_source_column AS "currency_source_column?",
                  source_link.version_column_name AS "source_version_column?",
                  source_link.linked_table_id AS "source_linked_table_id?",
                  output_link.version_column_name AS "output_version_column?",
                  projection.overridable AS "overridable?", projection.mode AS "projection_mode?"
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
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
        table_definition_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to load link and projection definitions: {error}"
    )))?;

    let mut links = Vec::<LinkMetadata>::new();
    let mut current_link_id = None;
    for row in rows {
        let link_id = row.column_id;
        if current_link_id != Some(link_id) {
            links.push(LinkMetadata {
                virtual_value: row.virtual_value,
                physical_name: row.link_name,
                display_name: row.link_display_name,
                version_column: row.version_column_name,
                target_table: row.target_table,
                target_table_id: row.target_table_id,
                projections: Vec::new(),
            });
            current_link_id = Some(link_id);
        }
        if let Some(output_display) = row.output_display {
            let incomplete = || crate::error::internal("Invalid link projection metadata: incomplete projection");
            let field_type = crate::table_definition::models::decode_field_type(
                &row.output_field_type.ok_or_else(incomplete)?,
                "output_field_type",
            ).map_err(row_error)?;
            links
                .last_mut()
                .expect("link was just inserted")
                .projections
                .push(ProjectionMetadata {
                    output_display,
                    mode: crate::table_definition::models::parse_link_mode(row.projection_mode.ok_or_else(incomplete)?)?,
                    linked_table_id: row.source_linked_table_id,
                    output_physical_name: row.output_physical.ok_or_else(incomplete)?,
                    source_physical_name: row.source_physical.ok_or_else(incomplete)?,
                    currency: row.output_currency,
                    row_currency: crate::column_types::row_currency::decode(
                        row.currency_column,
                        row.currency_fill,
                        row.currency_source_link,
                        row.currency_source_column,
                    ).map_err(row_error)?,
                    field_type,
                    source_display_name: row.source_display.ok_or_else(incomplete)?,
                    source_version_column: row.source_version_column,
                    output_version_column: row.output_version_column,
                    overridable: row.overridable.ok_or_else(incomplete)?,
                });
        }
    }
    Ok(links)
}

/// A nullable scalar holding the manual payload of an overridable copy.
pub(crate) struct OverridableValue {
    pub(crate) output: String,
    field_type: FieldType,
    currency: Option<String>,
}

pub(crate) async fn overridable_values(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
) -> Result<Vec<OverridableValue>, Status> {
    let rows = sqlx::query!(
        r#"SELECT output.physical_name, output.display_name, output.field_type, output.currency
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           WHERE output.table_definition_id = $1 AND projection.overridable
           ORDER BY output.ordinal"#,
        table_definition_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(OverridableValue {
                field_type: crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
                    .map_err(crate::error::internal)?,
                output: row.physical_name,
                currency: row.currency,
            })
        })
        .collect()
}

/// None follows the saved copy. Some(Cell::Empty) explicitly clears it.
#[derive(Clone, Debug)]
pub(crate) struct StoredCopy {
    pub(crate) manual: Option<Cell>,
    pub(crate) copied: Cell,
}

/// Each row's overridable values, keyed by row id and then by column.
pub(crate) async fn stored_copies(
    connection: &mut sqlx::PgConnection,
    table_definition_id: i64,
    values: &[OverridableValue],
    row_ids: &[i64],
) -> Result<HashMap<i64, HashMap<String, StoredCopy>>, Status> {
    if values.is_empty() || row_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_definition_id).await?;
    let relation = source
        .overrides_sql()
        .ok_or_else(|| crate::error::internal("Overridable linked values have no override source"))?;
    let mut currencies = HashMap::new();
    for value in values.iter().filter(|value| value.field_type.is_money() && value.currency.is_none()) {
        let (sql, _) = crate::column_types::row_currency::input_currency_sql(
            connection, table_definition_id, &value.output, "o.",
        ).await?;
        currencies.insert(&value.output, sql);
    }
    let selections = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let cast = crate::catalog::shared::cell::read_cast(&value.field_type);
            let extra = currencies.get(&value.output)
                .map(|sql| format!(", {sql} AS currency_{index}")).unwrap_or_default();
            format!(
                "o.{} AS {}, (o.{}){cast} AS {}, (o.{}){cast} AS {}{extra}",
                quote(&crate::catalog::shared::link_paths::manual_column(&value.output)),
                quote(&format!("manual_{index}")),
                quote(&value.output),
                quote(&format!("stored_{index}")),
                quote(&crate::catalog::shared::link_paths::copied_column(&value.output)),
                quote(&format!("copied_{index}")),
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT o.id, {selections} FROM {relation} o WHERE o.id = ANY($1)"
    )))
    .bind(row_ids)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let mut copies = HashMap::new();
    for row in rows {
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let mut row_copies = HashMap::new();
        for (index, value) in values.iter().enumerate() {
            let currency = if currencies.contains_key(&value.output) {
                row.try_get(format!("currency_{index}").as_str()).map_err(crate::error::internal)?
            } else {
                value.currency.clone()
            };
            let read = |alias: String| {
                Cell::read(&row, &alias, &value.field_type, currency.as_deref())
            };
            let marker = format!("manual_{index}");
            let manual: bool = row.try_get(marker.as_str()).map_err(crate::error::internal)?;
            row_copies.insert(value.output.clone(), StoredCopy {
                manual: manual.then(|| read(format!("stored_{index}"))).transpose()?,
                copied: read(format!("copied_{index}"))?,
            });
        }
        copies.insert(id, row_copies);
    }
    Ok(copies)
}

/// Entering the copied value by hand follows the copy, it is no override. Omission keeps the stored choice.
/// Leave only changed overrides in `data` and return what each field reads.
pub(super) fn settle_overrides(
    values: &[OverridableValue],
    projections: &[ProjectionWrite],
    stored: Option<&HashMap<String, StoredCopy>>,
    data: &mut PhysicalRow<Cell>,
    modes: &HashMap<String, super::value_overrides::OverrideWrite>,
    changes: &mut Vec<(String, Option<super::value_overrides::ManualOverride>)>,
) -> Result<(HashMap<String, Cell>, HashSet<String>), Status> {
    let mut effective = HashMap::new();
    let mut pinned = HashSet::new();
    for value in values {
        let projection = projections
            .iter()
            .find(|projection| projection.overridable && projection.output_physical_name == value.output);
        let current = stored.and_then(|stored| stored.get(&value.output));
        let copied = projection
            .map(|projection| projection.cell.clone())
            .or_else(|| current.map(|current| current.copied.clone()))
            .unwrap_or(Cell::Empty);
        let current = current.and_then(|stored| stored.manual.as_ref());
        let mode = modes.get(&value.output).copied();
        let manual = super::value_overrides::resolve(mode, data.get(&value.output), current)?
            .filter(|cell| mode.is_none() || !cell.same_value(&copied));
        if manual.is_some() {
            pinned.insert(value.output.clone());
        }
        // Compare payloads only after comparing intent. A transition between
        // automatic and manual NULL must still change the row revision.
        if same_override(current, manual.as_ref()) {
            data.remove(&value.output);
        } else {
            changes.push((value.output.clone(), manual.as_ref().map(|_| super::value_overrides::ManualOverride::copied())));
            data.insert(value.output.clone(), manual.clone().unwrap_or(Cell::Empty));
        }
        effective.insert(value.output.clone(), manual.unwrap_or(copied));
    }
    Ok((effective, pinned))
}

pub(super) fn same_override(before: Option<&Cell>, after: Option<&Cell>) -> bool {
    match (before, after) {
        (Some(old), Some(new)) => old.same_value(new),
        (None, None) => true,
        _ => false,
    }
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

    fn projection(output: &str, cell: Cell) -> ProjectionWrite {
        ProjectionWrite {
            target_row_id: None,
            output_physical_name: output.into(),
            cell,
            overridable: false,
        }
    }

    #[test]
    fn manual_empty_and_automatic_empty_are_distinct_even_across_source_changes() {
        use super::super::value_overrides::OverrideWrite;
        let output = "batch".to_owned();
        let copies = [OverridableValue { output: output.clone(), field_type: FieldType::Text, currency: None }];
        let mut changes = Vec::new();
        let mut data = PhysicalRow::from_storage(HashMap::from([(output.clone(), Cell::Empty)]));
        let modes = HashMap::from([(output.clone(), OverrideWrite::Manual)]);
        let mut original = projection(&output, Cell::Text("old batch".into()));
        original.overridable = true;
        let (values, pinned) = settle_overrides(&copies, &[original], None, &mut data, &modes, &mut changes).unwrap();
        assert_eq!(values[&output], Cell::Empty);
        assert!(pinned.contains(&output));
        assert_eq!(data[&output], Cell::Empty);
        assert!(matches!(changes.as_slice(), [(_, Some(_))]));

        changes.clear();
        data.clear();
        let stored = HashMap::from([(output.clone(), StoredCopy { copied: Cell::Empty, manual: Some(Cell::Empty) })]);
        let latest = Cell::Text("new batch".into());
        let mut refreshed = projection(&output, latest.clone());
        refreshed.overridable = true;
        let projections = [refreshed];
        let (values, pinned) = settle_overrides(
            &copies, &projections, Some(&stored), &mut data, &HashMap::new(), &mut changes,
        ).unwrap();
        assert_eq!(values[&output], Cell::Empty);
        assert!(pinned.contains(&output));
        assert!(changes.is_empty());
        assert!(data.is_empty());

        let modes = HashMap::from([(output.clone(), OverrideWrite::Automatic)]);
        let (values, pinned) = settle_overrides(
            &copies, &projections, Some(&stored), &mut data, &modes, &mut changes,
        ).unwrap();
        assert_eq!(values[&output], latest);
        assert!(pinned.is_empty());
        assert_eq!(data[&output], Cell::Empty);
        assert!(matches!(changes.as_slice(), [(_, None)]));
    }

    #[test]
    fn entering_the_copied_value_by_hand_is_not_an_override() {
        use super::super::value_overrides::OverrideWrite;
        use rust_decimal::Decimal;
        let output = "value".to_owned();
        let eur = |amount: &str| Cell::Money(common::iso_money::money_from_strings("EUR", amount).unwrap());
        let modes = HashMap::from([(output.clone(), OverrideWrite::Manual)]);
        for (field_type, copied, typed, other) in [
            (FieldType::Text, Cell::Text("sarza".into()), Cell::Text("sarza".into()), Cell::Text("Sarza".into())),
            (FieldType::Text, Cell::Empty, Cell::Text(String::new()), Cell::Text("sarza".into())),
            (FieldType::Numeric, Cell::Decimal(Decimal::new(1250, 2)), Cell::Decimal(Decimal::new(125, 1)), Cell::Empty),
            (FieldType::Money, eur("10.50"), eur("10.5"), eur("10.51")),
            (FieldType::Boolean, Cell::Boolean(false), Cell::Boolean(false), Cell::Empty),
            (FieldType::Link("cards".into()), Cell::Link { id: 7, revision: None },
                Cell::Link { id: 7, revision: Some(2) }, Cell::Link { id: 8, revision: None }),
        ] {
            let copies = [OverridableValue { output: output.clone(), field_type, currency: None }];
            // A new or automatic value, and one that was overridden until now.
            for manual in [None, Some(other.clone())] {
                let stored = HashMap::from([(output.clone(), StoredCopy { copied: copied.clone(), manual: manual.clone() })]);
                let mut data = PhysicalRow::from_storage(HashMap::from([(output.clone(), typed.clone())]));
                let mut changes = Vec::new();
                let (values, pinned) = settle_overrides(&copies, &[], Some(&stored), &mut data, &modes, &mut changes).unwrap();
                assert!(values[&output].same_value(&copied));
                assert!(pinned.is_empty());
                if manual.is_some() {
                    assert!(matches!(changes.as_slice(), [(_, None)]));
                    assert_eq!(data[&output], Cell::Empty);
                } else {
                    assert!(changes.is_empty());
                    assert!(data.is_empty());
                }

                let mut data = PhysicalRow::from_storage(HashMap::from([(output.clone(), other.clone())]));
                let (values, pinned) = settle_overrides(
                    &copies, &[], Some(&stored), &mut data, &modes, &mut Vec::new(),
                ).unwrap();
                assert!(values[&output].same_value(&other));
                assert!(pinned.contains(&output));
            }
        }
    }

    #[test]
    fn a_typed_value_is_compared_with_the_newly_linked_row_and_an_untouched_override_stays() {
        use super::super::value_overrides::OverrideWrite;
        let output = "price".to_owned();
        let copies = [OverridableValue { output: output.clone(), field_type: FieldType::Int, currency: None }];
        let stored = HashMap::from([(output.clone(), StoredCopy {
            copied: Cell::Integer(10), manual: Some(Cell::Integer(20)),
        })]);
        let mut moved = projection(&output, Cell::Integer(20));
        moved.overridable = true;
        let projections = [moved];
        let settle = |typed: Option<i64>| {
            let mut data = PhysicalRow::from_storage(typed.map(|n| (output.clone(), Cell::Integer(n))).into_iter().collect());
            let modes = typed.map(|_| (output.clone(), OverrideWrite::Manual)).into_iter().collect();
            settle_overrides(&copies, &projections, Some(&stored), &mut data, &modes, &mut Vec::new()).unwrap().1
        };
        assert!(settle(Some(20)).is_empty());
        assert!(settle(Some(10)).contains(&output));
        assert!(settle(None).contains(&output));
    }

    #[test]
    fn recalculating_a_link_keeps_manual_copies_in_the_script_context() {
        let mut row = PhysicalRow::from_storage(HashMap::from([("price".into(), Cell::Integer(10))]));
        let writes = LinkWrites {
            versions: vec![],
            projections: vec![projection("price", Cell::Integer(20))],
        };
        let mut projections = Vec::new();
        merge_link_writes(writes, &mut row, &mut vec![], &mut projections, &HashSet::from(["price".into()]));
        assert_eq!(row["price"], Cell::Integer(10));
        assert_eq!(projections[0].cell, Cell::Integer(20));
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
        merge_link_writes(writes, &mut row, &mut versions, &mut projections, &HashSet::new());
        assert_eq!(row.get("name"), Some(&Cell::Text("new".into())));
        assert_eq!(versions, vec![("other_version".to_owned(), Some(7)), ("customer_version".to_owned(), Some(2))]);
        let cells = projections.iter().map(|write| (write.output_physical_name.as_str(), &write.cell)).collect::<Vec<_>>();
        assert_eq!(cells, vec![("city", &Cell::Text("kept".into())), ("name", &Cell::Text("new".into()))]);
    }

    #[test]
    fn an_accepted_revision_is_taken_from_the_link_once() {
        let columns = vec![crate::table_definition::models::ColumnDeclaration::new(
            "1", FieldType::Link("customers".into()),
        )];
        let mut data = PhysicalRow::from_storage(HashMap::from([(
            "1".into(),
            Cell::Link {
                id: i64::MAX,
                revision: Some(2),
            },
        )]));
        let accepted = extract_accepted_revisions(&mut data, &columns).unwrap();
        assert_eq!(accepted["1"], 2);
        assert_eq!(link_row_id(&data["1"], "1").unwrap(), Some(i64::MAX));
        assert!(
            extract_accepted_revisions(&mut data, &columns)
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

}
