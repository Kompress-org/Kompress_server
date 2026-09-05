//! Link columns given as the target row's display value instead of its id.
//!
//! A link column stores the id of a row in the table it points at. A caller
//! holding that id sends it and nothing in here runs. A caller holding only
//! what the row is *called* --- a CSV written by hand, an export from a system
//! that never knew our ids --- sends the name instead, and this turns it into
//! the id before the rest of the write path sees the request. Everything
//! downstream therefore keeps working in ids alone: the validations, the
//! scripts, the link version pin, the projections and the foreign key are all
//! unchanged and unaware.
//!
//! What a row is called is the target table's own answer, `row_display_columns`
//! --- the same columns a picker labels its rows with. Several of them join
//! with single spaces and empty ones drop out, so the text that identifies a
//! row here is the text the user already reads everywhere else.
//!
//! The match is exact and whole. Nothing is trimmed, nothing is folded, and
//! nothing is scored: a bulk import runs with nobody watching, so a name that
//! is nearly right is refused rather than guessed at, and a name held by two
//! rows is refused rather than resolved to the first of them.

use common::proto::komp_ac::table_definition::ColumnDefinition;
use prost_types::{Value as ProtoValue, value::Kind};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::sync::Arc;
use tonic::Status;

use crate::catalog::row_data::PhysicalRow;
use crate::table_definition::models::link_target;

use super::link_projections::quote;

/// One link column of the table being written, and how its target names rows.
#[derive(Clone, Debug)]
struct LinkTarget {
    /// The physical column carrying the link.
    link_name: String,
    display_name: String,
    target_schema: String,
    target_table: String,
    /// Physical columns behind the target's `row_display_columns`, in their
    /// declared order. Empty when the target nominated none, which is what
    /// makes it impossible to name one of its rows by anything but an id.
    display_physical_names: Vec<String>,
}

/// Link metadata and label lookups already paid for, reused across the rows of
/// one bulk request.
///
/// A bulk insert is a loop of single inserts, so without this a 10,000-row file
/// would re-read the same link definitions and re-resolve the same handful of
/// labels 10,000 times. Both are keyed by identity rather than by row: the
/// links by the table being written, the ids by the target table and label, so
/// two links pointing at the same table share their answers.
#[derive(Default)]
pub(crate) struct LinkDisplayCache {
    links_by_table: HashMap<i64, Arc<Vec<LinkTarget>>>,
    ids_by_label: HashMap<(String, String, String), i64>,
}

impl LinkDisplayCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }
}

/// Replaces every link value given as a display label with the target row's id.
///
/// Values that are already ids are left exactly as they are, which is what lets
/// an exported file --- links and all --- be imported back unchanged.
pub(crate) async fn resolve_link_display_values(
    db_pool: &PgPool,
    table_definition_id: i64,
    stored_columns: &[ColumnDefinition],
    data: &mut PhysicalRow<ProtoValue>,
    mut cache: Option<&mut LinkDisplayCache>,
) -> Result<(), Status> {
    // Established from the column definitions already in hand, so a request
    // whose links carry ids --- every request from a form, and every row of an
    // exported file --- reaches the database no differently than before.
    let labelled = stored_columns
        .iter()
        .filter(|column| link_target(&column.field_type).is_some())
        .filter_map(|column| {
            let label = display_label(data.get(&column.name)?)?;
            Some((column.name.clone(), label))
        })
        .collect::<Vec<_>>();
    if labelled.is_empty() {
        return Ok(());
    }

    let cached_links;
    let owned_links;
    let links = match cache.as_deref_mut() {
        Some(cache) => {
            cached_links = match cache.links_by_table.get(&table_definition_id) {
                Some(links) => links.clone(),
                None => {
                    let links = Arc::new(load_link_targets(db_pool, table_definition_id).await?);
                    cache
                        .links_by_table
                        .insert(table_definition_id, links.clone());
                    links
                }
            };
            cached_links.as_slice()
        }
        None => {
            owned_links = load_link_targets(db_pool, table_definition_id).await?;
            owned_links.as_slice()
        }
    };

    for (link_name, label) in labelled {
        let link = links
            .iter()
            .find(|link| link.link_name == link_name)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Column '{link_name}' is declared a link but has no link definition"
                ))
            })?;

        if link.display_physical_names.is_empty() {
            return Err(Status::invalid_argument(format!(
                "Link '{}' can only be given as a row id: table '{}' has no row display columns",
                link.display_name, link.target_table
            )));
        }

        let target_row_id = resolve_label(db_pool, link, &label, cache.as_deref_mut()).await?;
        data.insert(
            link.link_name.clone(),
            ProtoValue {
                kind: Some(Kind::StringValue(target_row_id.to_string())),
            },
        );
    }

    Ok(())
}

/// Resolves import columns that the caller explicitly declared to contain row
/// display values. Unlike the general write-path heuristic, numeric text is a
/// display value here rather than a row id.
pub(crate) async fn resolve_import_link_display_values(
    db_pool: &PgPool,
    table_definition_id: i64,
    display_columns: &[String],
    data: &mut PhysicalRow<ProtoValue>,
    mut cache: Option<&mut LinkDisplayCache>,
) -> Result<(), Status> {
    if display_columns.is_empty() {
        return Ok(());
    }

    let cached_links;
    let owned_links;
    let links = match cache.as_deref_mut() {
        Some(cache) => {
            cached_links = match cache.links_by_table.get(&table_definition_id) {
                Some(links) => links.clone(),
                None => {
                    let links = Arc::new(load_link_targets(db_pool, table_definition_id).await?);
                    cache.links_by_table.insert(table_definition_id, links.clone());
                    links
                }
            };
            cached_links.as_slice()
        }
        None => {
            owned_links = load_link_targets(db_pool, table_definition_id).await?;
            owned_links.as_slice()
        }
    };

    for link_name in display_columns {
        let link = links
            .iter()
            .find(|link| &link.link_name == link_name)
            .ok_or_else(|| Status::invalid_argument(format!(
                "Column '{link_name}' is not a link column"
            )))?;
        let Some(value) = data.get(link_name) else {
            continue;
        };
        let Some(Kind::StringValue(label)) = &value.kind else {
            return Err(Status::invalid_argument(format!(
                "Link '{link_name}' display value must be text"
            )));
        };
        if label.is_empty() {
            continue;
        }
        if link.display_physical_names.is_empty() {
            return Err(Status::invalid_argument(format!(
                "Link '{}' can only be given as a row id: table '{}' has no row display columns",
                link.display_name, link.target_table
            )));
        }

        let target_row_id = resolve_label(db_pool, link, label, cache.as_deref_mut()).await?;
        data.insert(
            link_name.clone(),
            ProtoValue {
                kind: Some(Kind::StringValue(target_row_id.to_string())),
            },
        );
    }

    Ok(())
}

/// The label a value carries, or `None` when the value is not one.
///
/// An id is a number however it is spelled, so anything that reads as one is
/// left to the rest of the write path. Everything else that carries text is a
/// label. The consequence is worth stating plainly: a table whose display
/// column holds digits cannot be linked to by that value, because the digits
/// are an id first.
fn display_label(value: &ProtoValue) -> Option<String> {
    let Some(Kind::StringValue(text)) = &value.kind else {
        return None;
    };
    if text.is_empty() || text.parse::<i64>().is_ok() {
        return None;
    }
    Some(text.clone())
}

async fn resolve_label(
    db_pool: &PgPool,
    link: &LinkTarget,
    label: &str,
    cache: Option<&mut LinkDisplayCache>,
) -> Result<i64, Status> {
    let key = (
        link.target_schema.clone(),
        link.target_table.clone(),
        label.to_string(),
    );
    if let Some(cache) = &cache
        && let Some(id) = cache.ids_by_label.get(&key)
    {
        return Ok(*id);
    }

    // Every display column cast to text and joined the way the row's label is
    // written everywhere else: single spaces, empty parts dropped rather than
    // left as gaps.
    let parts = link
        .display_physical_names
        .iter()
        .map(|name| format!("NULLIF({}::TEXT, '')", quote(name)))
        .collect::<Vec<_>>()
        .join(", ");
    // Two rows are as much as this needs to see: one answers the lookup, the
    // second is the whole of what makes the answer unusable.
    let sql = format!(
        "SELECT id FROM {}.{} WHERE concat_ws(' ', {}) = $1 AND deleted = FALSE LIMIT 2",
        quote(&link.target_schema),
        quote(&link.target_table),
        parts,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(label)
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to look up linked row by name: {error}"))
        })?;

    let target_row_id = match rows.as_slice() {
        [row] => row.try_get::<i64, _>("id").map_err(|error| {
            crate::error::internal(format!("Invalid linked row id: {error}"))
        })?,
        [] => {
            return Err(Status::invalid_argument(format!(
                "Link '{}' has no row in '{}' displayed as '{}'",
                link.display_name, link.target_table, label
            )));
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "Link '{}' matches more than one row in '{}' displayed as '{}'; give the row id instead",
                link.display_name, link.target_table, label
            )));
        }
    };

    if let Some(cache) = cache {
        cache.ids_by_label.insert(key, target_row_id);
    }
    Ok(target_row_id)
}

async fn load_link_targets(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<Vec<LinkTarget>, Status> {
    let rows = sqlx::query(
        r#"SELECT link_column.physical_name AS link_name, link_column.display_name,
                  target.id AS target_id,
                  target.table_name AS target_table,
                  target.row_display_columns AS row_display_columns,
                  target_schema.name AS target_schema
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load link definitions: {error}"))
    })?;

    let mut links = Vec::with_capacity(rows.len());
    for row in rows {
        let row_error =
            |error| crate::error::internal(format!("Invalid link definition: {error}"));
        let target_id: i64 = row.try_get("target_id").map_err(row_error)?;
        let display_names: Vec<String> =
            row.try_get("row_display_columns").map_err(row_error)?;
        links.push(LinkTarget {
            link_name: row.try_get("link_name").map_err(row_error)?,
            display_name: row.try_get("display_name").map_err(row_error)?,
            target_schema: row.try_get("target_schema").map_err(row_error)?,
            target_table: row.try_get("target_table").map_err(row_error)?,
            display_physical_names: display_physical_names(
                db_pool,
                target_id,
                &display_names,
            )
            .await?,
        });
    }
    Ok(links)
}

/// The physical columns behind a table's display column names.
///
/// `row_display_columns` holds aliases, which is what a rename rewrites; the
/// physical names are what a query has to speak. A display column with no
/// mapping is a broken definition rather than a column to quietly skip, since
/// skipping it would silently widen what a label matches.
async fn display_physical_names(
    db_pool: &PgPool,
    table_definition_id: i64,
    display_names: &[String],
) -> Result<Vec<String>, Status> {
    if display_names.is_empty() {
        return Ok(Vec::new());
    }

    let rows = sqlx::query(
        r#"SELECT display_name, physical_name
           FROM table_definition_columns
           WHERE table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load display column mapping: {error}"))
    })?;

    let mut physical_by_display = HashMap::with_capacity(rows.len());
    for row in rows {
        let row_error =
            |error| crate::error::internal(format!("Invalid column mapping: {error}"));
        let display: String = row.try_get("display_name").map_err(row_error)?;
        let physical: String = row.try_get("physical_name").map_err(row_error)?;
        physical_by_display.insert(display, physical);
    }

    display_names
        .iter()
        .map(|display| {
            physical_by_display.get(display).cloned().ok_or_else(|| {
                crate::error::internal(format!(
                    "Row display column '{display}' has no physical column"
                ))
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string(value: &str) -> ProtoValue {
        ProtoValue {
            kind: Some(Kind::StringValue(value.to_string())),
        }
    }

    #[test]
    fn text_that_is_not_a_number_is_a_label() {
        assert_eq!(display_label(&string("aaa")).as_deref(), Some("aaa"));
        assert_eq!(
            display_label(&string("Acme s.r.o.")).as_deref(),
            Some("Acme s.r.o.")
        );
    }

    #[test]
    fn an_id_is_left_for_the_rest_of_the_write_path() {
        assert_eq!(display_label(&string("42")), None);
        assert_eq!(display_label(&string("-42")), None);
        assert_eq!(display_label(&string("")), None);
        assert_eq!(
            display_label(&ProtoValue {
                kind: Some(Kind::NumberValue(42.0))
            }),
            None
        );
        assert_eq!(
            display_label(&ProtoValue {
                kind: Some(Kind::NullValue(0))
            }),
            None
        );
    }

    #[test]
    fn a_label_is_taken_exactly_as_it_arrived() {
        // Trimming here would let a link accept spellings every other column of
        // the same file rejects.
        assert_eq!(display_label(&string(" 42")).as_deref(), Some(" 42"));
        assert_eq!(display_label(&string("aaa ")).as_deref(), Some("aaa "));
    }
}
