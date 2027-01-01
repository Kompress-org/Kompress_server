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

use crate::column_types::temporal::InstantText;
use crate::table_definition::models::ColumnDeclaration;
use sqlx::PgConnection;
use std::collections::{HashMap, hash_map::Entry};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;

use super::joined as joined_label;

/// One link column of the table being written, and how its target names rows.
#[derive(Clone, Debug)]
pub(crate) struct LinkTarget {
    /// The physical column carrying the link.
    pub(crate) link_name: String,
    pub(crate) display_name: String,
    pub(crate) target_id: i64,
    pub(crate) target_table: String,
    read_source: String,
    source: crate::catalog::shared::table_source::TableSource,
    active: tokio::sync::OnceCell<String>,
    /// Physical columns behind the target's `row_display_columns`, in their
    /// declared order. Empty when the target nominated none, which is what
    /// makes it impossible to name one of its rows by anything but an id.
    pub(crate) display_columns: Vec<DisplayColumn>,
    /// Every column of the target under its public name, for an import that
    /// matches the link by one of them.
    pub(crate) columns: Vec<(String, DisplayColumn)>,
}

impl LinkTarget {
    /// Compile the owner path once per rule. The predicate still reads the
    /// current retirement state on every lookup.
    async fn active_candidates(&self, connection: &mut PgConnection) -> Result<String, Status> {
        let mut active = if self.source.storage.as_ref().is_none_or(|storage| storage.deletion.is_soft_delete()) {
            "candidate.deleted = FALSE".to_owned()
        } else {
            "TRUE".to_owned()
        };
        if self.source.has_retirement_columns() {
            let view = crate::tables_data::RetirementView::load(connection, self.target_id, &self.source).await?;
            active.push_str(&format!(
                " AND NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = candidate.id AND retired.retired_at IS NOT NULL)",
                view.relation,
            ));
        }
        Ok(active)
    }
}

/// A physical column of a link's target.
#[derive(Clone, Debug)]
pub(crate) struct DisplayColumn {
    pub(crate) name: String,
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
    links_by_table: HashMap<i64, Vec<LinkTarget>>,
    ids_by_label: LabelMatches,
}

/// The target table ID, the physical column the label is looked up in
/// (`None` for the row display value).
type LabelKey = (i64, Option<String>);

#[derive(Clone, Copy)]
pub(crate) enum LabelMatch {
    Missing,
    Unique(i64),
    Ambiguous,
}

pub(crate) type LabelMatches = HashMap<LabelKey, HashMap<String, LabelMatch>>;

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
    connection: &mut PgConnection,
    table_definition_id: i64,
    stored_columns: &[ColumnDeclaration],
    data: &mut PhysicalRow<Cell>,
    cache: Option<&mut LinkDisplayCache>,
) -> Result<(), Status> {
    // Established from the column definitions already in hand, so a request
    // whose links carry ids --- every request from a form, and every row of an
    // exported file --- reaches the database no differently than before.
    let labelled = stored_columns
        .iter()
        .filter(|column| column.field_type.link_target().is_some())
        .filter_map(|column| {
            let label = display_label(data.get(&column.name)?)?;
            Some((column.name.clone(), label))
        })
        .collect::<Vec<_>>();
    if labelled.is_empty() {
        return Ok(());
    }

    let owned_links;
    let (links, mut ids_by_label) = match cache {
        Some(cache) => {
            let links = match cache.links_by_table.entry(table_definition_id) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(load_link_targets(&mut *connection, table_definition_id).await?)
                }
            };
            (links.as_slice(), Some(&mut cache.ids_by_label))
        }
        None => {
            owned_links = load_link_targets(&mut *connection, table_definition_id).await?;
            (owned_links.as_slice(), None)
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

        if link.display_columns.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-797f421f80ab",
                &[
                    ("v0", format!("{}", link.display_name)),
                    ("v1", format!("{}", link.target_table)),
                ],
            ));
        }

        let target_row_id = resolve_label(
            &mut *connection,
            link,
            &link.display_columns,
            None,
            &label,
            ids_by_label.as_deref_mut(),
        )
        .await?;
        data.insert(
            link.link_name.clone(),
            Cell::Link {
                id: target_row_id,
                version: None,
            },
        );
    }

    Ok(())
}

/// The label a value carries, or `None` when the value is not one.
///
/// An id arrives as a link value, so any non-empty text is a label, digits
/// included.
fn display_label(value: &Cell) -> Option<String> {
    match value {
        Cell::Text(text) if !text.is_empty() => Some(text.clone()),
        _ => None,
    }
}

/// Finds the one row of the link's target whose `columns` spell `label`.
/// `matched_column` is the public name of the single column an import chose
/// to match by, and `None` when `columns` are the row display columns.
///
/// Bulk callers retain the complete label index, including ambiguous labels.
pub(crate) async fn resolve_label(
    connection: &mut PgConnection,
    link: &LinkTarget,
    columns: &[DisplayColumn],
    matched_column: Option<&str>,
    label: &str,
    ids_by_label: Option<&mut LabelMatches>,
) -> Result<i64, Status> {
    let target_row_id = match find_link(connection, link, LinkSearch::Label {
        columns, matched_column, label, ids_by_label,
    }).await? {
        LabelMatch::Unique(id) => id,
        found => {
            let none = matches!(found, LabelMatch::Missing);
            let status = match matched_column {
                Some(column) => crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    if none {
                        "server-import-link-match-none"
                    } else {
                        "server-import-link-match-many"
                    },
                    &[
                        ("link", link.display_name.clone()),
                        ("table", link.target_table.clone()),
                        ("column", column.to_string()),
                        ("value", label.to_string()),
                    ],
                ),
                None => crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    if none {
                        "server-template-ea8abcd4e8cf"
                    } else {
                        "server-template-5ef19c2b0b32"
                    },
                    &[
                        ("v0", format!("{}", link.display_name)),
                        ("v1", format!("{}", link.target_table)),
                        ("v2", format!("{}", label)),
                    ],
                ),
            };
            let args = &[
                ("table", link.target_table.clone()),
                ("column", matched_column.unwrap_or_default().to_owned()),
                ("value", label.to_owned()),
            ];
            return Err(common::grpc_error::with_import_row_problem(status,
                &common::proto::kompress::tables_data::ImportRowProblem {
                    title: crate::i18n::text_args(if none { "server-import-link-not-found" } else { "server-import-link-several" }, &[]),
                    column: link.display_name.clone(),
                    received: Some(label.to_owned()),
                    database: crate::i18n::text_args(match (matched_column.is_some(), none) {
                        (true, true) => "server-import-link-column-none",
                        (true, false) => "server-import-link-column-many",
                        (false, true) => "server-import-link-display-none",
                        (false, false) => "server-import-link-display-many",
                    }, args),
                    help: crate::i18n::text_args(if none { "server-import-link-missing-help" } else { "server-import-link-many-help" }, args),
                    ..Default::default()
                }));
        }
    };

    Ok(target_row_id)
}

pub(crate) enum LinkSearch<'a> {
    Label {
        columns: &'a [DisplayColumn],
        matched_column: Option<&'a str>,
        label: &'a str,
        ids_by_label: Option<&'a mut LabelMatches>,
    },
    Values {
        predicate: sqlx::AssertSqlSafe<String>,
        parameters: sqlx::postgres::PgArguments,
    },
}

/// Labels use the bulk import index. Typed predicates run on the current
/// transaction so they also see rows just written by this document.
pub(crate) async fn find_link(
    connection: &mut PgConnection,
    link: &LinkTarget,
    search: LinkSearch<'_>,
) -> Result<LabelMatch, Status> {
    let (columns, matched_column, label, ids_by_label) = match search {
        LinkSearch::Values { predicate, parameters } => {
            let active = link.active.get_or_try_init(|| link.active_candidates(connection)).await?;
            let sql = format!("SELECT id FROM {} candidate WHERE {} AND {} LIMIT 2",
                link.read_source, active, predicate.0);
            let ids = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), parameters)
                .fetch_all(connection).await.map_err(crate::error::internal)?;
            return Ok(match ids.as_slice() {
                [] => LabelMatch::Missing,
                [id] => LabelMatch::Unique(*id),
                _ => LabelMatch::Ambiguous,
            });
        }
        LinkSearch::Label { columns, matched_column, label, ids_by_label } =>
            (columns, matched_column, label, ids_by_label),
    };
    let key = (link.target_id, matched_column.map(|_| columns[0].name.clone()));
    let owned;
    let labels: &HashMap<String, LabelMatch> = match ids_by_label {
        Some(cache) => match cache.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(label_index(connection, link, columns).await?),
        },
        None => {
            owned = label_index(connection, link, columns).await?;
            &owned
        }
    };
    Ok(labels.get(label).copied().unwrap_or(LabelMatch::Missing))
}

async fn label_index(
    connection: &mut PgConnection,
    link: &LinkTarget,
    columns: &[DisplayColumn],
) -> Result<HashMap<String, LabelMatch>, Status> {
    let sql = format!("SELECT id FROM {} candidate WHERE deleted = FALSE", link.read_source);
    let ids = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
        .fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let requested = ids.into_iter().map(|id| (id, 0)).collect::<Vec<_>>();
    let names = columns.iter().map(|column| link.columns.iter()
        .find(|(_, target)| target.name == column.name).map(|(name, _)| name.clone())
        .ok_or_else(|| crate::error::internal("Missing label column"))).collect::<Result<Vec<_>, _>>()?;
    let labels = super::label_rows(&mut *connection, link.target_id, &requested, Some(&names), super::MAX_DEPTH, InstantText::Canonical).await?;
    let mut index = HashMap::new();
    for ((id, _), parts) in labels {
        index.entry(joined_label(&parts)).and_modify(|value| *value = LabelMatch::Ambiguous)
            .or_insert(LabelMatch::Unique(id));
    }
    Ok(index)
}

pub(crate) async fn load_link_targets(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> Result<Vec<LinkTarget>, Status> {
    let rows = sqlx::query!(
        r#"SELECT link_column.physical_name AS link_name, link_column.display_name,
                  target.id AS target_id,
                  target.table_name AS target_table,
                  target.row_display_columns AS row_display_columns
           FROM table_definition_links link
           JOIN table_definition_columns link_column ON link_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1 AND target.deleted = FALSE"#,
        table_definition_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load link definitions: {error}")))?;

    let mut links = Vec::with_capacity(rows.len());
    for row in rows {
        let target_id = row.target_id;
        let columns = target_columns(&mut *connection, target_id).await?;
        let source = crate::catalog::shared::table_source::load(&mut *connection, target_id).await?;
        links.push(LinkTarget {
            link_name: row.link_name,
            display_name: row.display_name,
            target_id,
            target_table: row.target_table,
            read_source: source.read_sql(),
            source,
            active: tokio::sync::OnceCell::new(),
            display_columns: display_columns(&columns, &row.row_display_columns)?,
            columns,
        });
    }
    Ok(links)
}

pub(crate) async fn row_reference(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    row_id: i64,
    column: &str,
) -> Result<common::proto::kompress::tables_data::ImportRowReference, Status> {
    let row = sqlx::query!(
        r#"SELECT schema_meta.name, definition.table_name, definition.row_display_columns
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.id = $1 AND definition.deleted = FALSE"#,
        table_id,
    )
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let label = if row.row_display_columns.is_empty() { String::new() } else { row_label(tx, table_id, row_id).await? };
    Ok(common::proto::kompress::tables_data::ImportRowReference {
        profile_name: row.name,
        table_name: row.table_name,
        row_id,
        label,
        column: column.to_owned(),
    })
}

use super::row_label;

/// Every column of a link's target, under its public name.
async fn target_columns(
    connection: &mut PgConnection,
    table_definition_id: i64,
) -> Result<Vec<(String, DisplayColumn)>, Status> {
    let rows = sqlx::query!(
        "SELECT display_name, physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_definition_id,
    ).fetch_all(connection).await.map_err(crate::error::internal)?;
    let mut columns = Vec::with_capacity(rows.len());
    for row in rows {
        columns.push((
            row.display_name,
            DisplayColumn {
                name: row.physical_name,
            },
        ));
    }
    Ok(columns)
}

/// The physical columns behind a table's display column names.
///
/// `row_display_columns` holds aliases, which is what a rename rewrites; the
/// physical names are what a query has to speak. A display column with no
/// mapping is a broken definition rather than a column to quietly skip, since
/// skipping it would silently widen what a label matches.
fn display_columns(
    columns: &[(String, DisplayColumn)],
    display_names: &[String],
) -> Result<Vec<DisplayColumn>, Status> {
    display_names
        .iter()
        .map(|display| {
            columns
                .iter()
                .find(|(name, _)| name == display)
                .map(|(_, column)| column.clone())
                .ok_or_else(|| {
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

    fn string(value: &str) -> Cell {
        Cell::Text(value.to_string())
    }

    #[test]
    fn row_labels_skip_empty_parts_and_preserve_spaces() {
        assert_eq!(joined_label(&["".into(), "Acme".into(), "".into(), "10.50".into()]), "Acme 10.50");
        assert_eq!(joined_label(&[" Acme ".into(), "".into()]), " Acme ");
        assert_eq!(joined_label(&[]), "");
    }

    #[test]
    fn text_is_a_label() {
        assert_eq!(display_label(&string("aaa")).as_deref(), Some("aaa"));
        assert_eq!(
            display_label(&string("Acme s.r.o.")).as_deref(),
            Some("Acme s.r.o.")
        );
        assert_eq!(display_label(&string("42")).as_deref(), Some("42"));
    }

    #[test]
    fn an_id_is_left_for_the_rest_of_the_write_path() {
        assert_eq!(display_label(&string("")), None);
        assert_eq!(
            display_label(&Cell::Link {
                id: 42,
                version: None
            }),
            None
        );
        assert_eq!(display_label(&Cell::Integer(42)), None);
        assert_eq!(display_label(&Cell::Empty), None);
    }

    #[test]
    fn a_label_is_taken_exactly_as_it_arrived() {
        // Trimming here would let a link accept spellings every other column of
        // the same file rejects.
        assert_eq!(display_label(&string(" 42")).as_deref(), Some(" 42"));
        assert_eq!(display_label(&string("aaa ")).as_deref(), Some("aaa "));
    }

}
