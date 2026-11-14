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

use common::field_type::FieldType;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use crate::table_definition::models::ColumnDeclaration;
use futures::TryStreamExt;
use sqlx::{PgPool, Row};
use std::collections::{HashMap, hash_map::Entry};
use tonic::Status;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;

use super::link_projections::quote;

/// One link column of the table being written, and how its target names rows.
#[derive(Clone, Debug)]
pub(crate) struct LinkTarget {
    /// The physical column carrying the link.
    pub(crate) link_name: String,
    pub(crate) display_name: String,
    pub(crate) target_id: i64,
    target_schema: String,
    pub(crate) target_table: String,
    read_source: String,
    /// Physical columns behind the target's `row_display_columns`, in their
    /// declared order. Empty when the target nominated none, which is what
    /// makes it impossible to name one of its rows by anything but an id.
    pub(crate) display_columns: Vec<DisplayColumn>,
    /// Every column of the target under its public name, for an import that
    /// matches the link by one of them.
    pub(crate) columns: Vec<(String, DisplayColumn)>,
}

/// A physical column of a link's target, with what `column_text` needs to
/// spell it the way the target's rows are shown.
#[derive(Clone, Debug)]
pub(crate) struct DisplayColumn {
    pub(crate) name: String,
    field_type: FieldType,
    currency: Option<String>,
    /// The column of the row holding this amount's currency, when it has one.
    row_currency: crate::column_types::row_currency::RowCurrency,
    currency_sql: Option<String>,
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
    ids_by_label: HashMap<LabelKey, i64>,
}

/// The target schema and table, the physical column the label is looked up in
/// (`None` for the row display value), and the label.
pub(crate) type LabelKey = (String, String, Option<String>, String);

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
                    entry.insert(load_link_targets(db_pool, table_definition_id).await?)
                }
            };
            (links.as_slice(), Some(&mut cache.ids_by_label))
        }
        None => {
            owned_links = load_link_targets(db_pool, table_definition_id).await?;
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
            db_pool,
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
/// Known speed-up gap: each distinct label scans the whole target, unindexed.
/// Reading the columns once per import into a label-to-id map would fix it.
pub(crate) async fn resolve_label(
    db_pool: &PgPool,
    link: &LinkTarget,
    columns: &[DisplayColumn],
    matched_column: Option<&str>,
    label: &str,
    ids_by_label: Option<&mut HashMap<LabelKey, i64>>,
) -> Result<i64, Status> {
    let key = (
        link.target_schema.clone(),
        link.target_table.clone(),
        matched_column.map(|_| columns[0].name.clone()),
        label.to_string(),
    );
    if let Some(ids_by_label) = &ids_by_label
        && let Some(id) = ids_by_label.get(&key)
    {
        return Ok(*id);
    }

    let rows = if columns
        .iter()
        .any(|column| reads_natively(&column.field_type))
    {
        let selections = columns
            .iter()
            .map(|column| {
                let name = quote(&column.name);
                if reads_natively(&column.field_type) {
                    name
                } else {
                    format!("{name}::TEXT AS {name}")
                }
            })
            .chain(columns.iter().filter_map(|column| {
                let currency_column = column.row_currency.currency_key()?;
                Some(format!(
                    "{} AS {}",
                    column.currency_sql.as_deref()?,
                    quote(&crate::column_types::row_currency::currency_alias(currency_column)),
                ))
            }))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT id, {selections} FROM {} candidate WHERE deleted = FALSE",
            link.read_source
        );
        let mut candidates = sqlx::query(sqlx::AssertSqlSafe(sql)).fetch(db_pool);
        let mut matches = Vec::new();
        while let Some(row) = candidates
            .try_next()
            .await
            .map_err(crate::error::internal)?
        {
            let parts = columns
                .iter()
                .map(|column| {
                    let currency = match column.row_currency.currency_key() {
                        Some(currency_column) => row
                            .try_get::<Option<String>, _>(
                                crate::column_types::row_currency::currency_alias(currency_column)
                                    .as_str(),
                            )
                            .map_err(crate::error::internal)?,
                        None => column.currency.clone(),
                    };
                    column_text(
                        &row,
                        &column.name,
                        &column.name,
                        Some(&column.field_type),
                        currency.as_deref(),
                        InstantText::Canonical,
                    )
                })
                .collect::<Result<Vec<_>, Status>>()?;
            if joined_label(&parts) == label
            {
                matches.push(row);
                if matches.len() == 2 {
                    break;
                }
            }
        }
        matches
    } else {
        let parts = columns
            .iter()
            .map(|column| format!("NULLIF({}::TEXT, '')", quote(&column.name)))
            .collect::<Vec<_>>()
            .join(", ");
        // Two rows are as much as this needs to see: one answers the lookup, the
        // second is the whole of what makes the answer unusable.
        let sql = format!(
            "SELECT id FROM {} candidate WHERE concat_ws(' ', {}) = $1 AND deleted = FALSE LIMIT 2",
            link.read_source, parts,
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(label)
            .fetch_all(db_pool)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to look up linked row by name: {error}"))
            })?
    };

    let target_row_id = match rows.as_slice() {
        [row] => row
            .try_get::<i64, _>("id")
            .map_err(|error| crate::error::internal(format!("Invalid linked row id: {error}")))?,
        found => {
            let none = found.is_empty();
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
                &common::proto::komp_ac::tables_data::ImportRowProblem {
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

    if let Some(ids_by_label) = ids_by_label {
        ids_by_label.insert(key, target_row_id);
    }
    Ok(target_row_id)
}

pub(crate) async fn load_link_targets(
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
    .map_err(|error| crate::error::internal(format!("Failed to load link definitions: {error}")))?;

    let mut links = Vec::with_capacity(rows.len());
    for row in rows {
        let row_error = |error| crate::error::internal(format!("Invalid link definition: {error}"));
        let target_id: i64 = row.try_get("target_id").map_err(row_error)?;
        let display_names: Vec<String> = row.try_get("row_display_columns").map_err(row_error)?;
        let columns = target_columns(db_pool, target_id).await?;
        links.push(LinkTarget {
            link_name: row.try_get("link_name").map_err(row_error)?,
            display_name: row.try_get("display_name").map_err(row_error)?,
            target_id,
            target_schema: row.try_get("target_schema").map_err(row_error)?,
            target_table: row.try_get("target_table").map_err(row_error)?,
            read_source: crate::catalog::shared::table_source::load(db_pool, target_id)
                .await?
                .read_sql(),
            display_columns: display_columns(&columns, &display_names)?,
            columns,
        });
    }
    Ok(links)
}

fn joined_label(parts: &[String]) -> String {
    parts.iter().filter(|part| !part.is_empty()).map(String::as_str).collect::<Vec<_>>().join(" ")
}

pub(crate) async fn row_reference(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    row_id: i64,
    column: &str,
) -> Result<common::proto::komp_ac::tables_data::ImportRowReference, Status> {
    let row = sqlx::query(
        r#"SELECT schema_meta.name, definition.table_name, definition.row_display_columns
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.id = $1"#,
    )
        .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let display_columns: Vec<String> = row.try_get("row_display_columns").map_err(crate::error::internal)?;
    let label = if display_columns.is_empty() { String::new() } else { row_label(tx, table_id, row_id).await? };
    Ok(common::proto::komp_ac::tables_data::ImportRowReference {
        profile_name: row.try_get("name").map_err(crate::error::internal)?,
        table: row.try_get("table_name").map_err(crate::error::internal)?,
        row_id,
        label,
        column: column.to_owned(),
    })
}

pub(crate) async fn row_label(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: i64,
    row_id: i64,
) -> Result<String, Status> {
    let names = sqlx::query_scalar::<_, Vec<String>>("SELECT row_display_columns FROM table_definitions WHERE id = $1")
        .bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if names.is_empty() {
        return Ok(format!("#{row_id}"));
    }
    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_id, &[])
        .await.map_err(crate::error::internal)?;
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut **tx, table_id, &mappings).await?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    let mut selections = Vec::new();
    let mut columns = Vec::new();
    for name in names {
        let column = mappings.iter().find(|column| column.display_name == name)
            .ok_or_else(|| crate::error::internal("Missing row display column"))?;
        let quoted = quote(&column.physical_name);
        selections.push(if reads_natively(&column.field_type) { quoted } else { format!("{quoted}::TEXT AS {quoted}") });
        if let Some(key) = column.row_currency.currency_key() {
            let expression = crate::column_types::row_currency::currency_sql(&column.row_currency, "candidate.", &sources)?
                .ok_or_else(|| crate::error::internal("Missing row display currency"))?;
            selections.push(format!("{expression} AS {}", quote(&crate::column_types::row_currency::currency_alias(key))));
        }
        columns.push(column);
    }
    let sql = format!("SELECT {} FROM {} candidate WHERE id = $1", selections.join(", "), source.read_sql());
    let row = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(row_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let mut parts = Vec::new();
    for column in columns {
        let currency = match column.row_currency.currency_key() {
            Some(key) => row.try_get::<Option<String>, _>(crate::column_types::row_currency::currency_alias(key).as_str()).map_err(crate::error::internal)?,
            None => column.currency.clone(),
        };
        let part = column_text(&row, &column.physical_name, &column.physical_name, Some(&column.field_type), currency.as_deref(), InstantText::Canonical)?;
        if !part.is_empty() { parts.push(part); }
    }
    Ok(joined_label(&parts))
}

/// Every column of a link's target, under its public name.
async fn target_columns(
    db_pool: &PgPool,
    table_definition_id: i64,
) -> Result<Vec<(String, DisplayColumn)>, Status> {
    let rows = sqlx::query(
        r#"SELECT display_name, physical_name, field_type, currency, currency_column,
                  currency_fill, currency_source_link, currency_source_column
           FROM table_definition_columns
           WHERE table_definition_id = $1"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load display column mapping: {error}"))
    })?;

    let mappings = crate::catalog::shared::column_mapping::load_table_column_mappings(db_pool, table_definition_id, &[]).await.map_err(crate::error::internal)?;
    let sources = {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        crate::column_types::row_currency::CurrencySources::load(&mut connection, table_definition_id, &mappings).await?
    };
    let mut columns = Vec::with_capacity(rows.len());
    for row in rows {
        let row_error = |error| crate::error::internal(format!("Invalid column mapping: {error}"));
        let display: String = row.try_get("display_name").map_err(row_error)?;
        let physical: String = row.try_get("physical_name").map_err(row_error)?;
        let field_type = crate::table_definition::models::read_field_type(&row, "field_type").map_err(row_error)?;
        let currency: Option<String> = row.try_get("currency").map_err(row_error)?;
        let row_currency = crate::column_types::row_currency::RowCurrency::read(&row).map_err(row_error)?;
        let currency_sql = crate::column_types::row_currency::currency_sql(&row_currency, "candidate.", &sources)?;
        columns.push((
            display,
            DisplayColumn {
                name: physical,
                field_type,
                currency,
                row_currency,
                currency_sql,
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

    fn column(name: &str, field_type: FieldType, currency: Option<&str>) -> DisplayColumn {
        DisplayColumn {
            name: name.into(),
            field_type,
            currency: currency.map(Into::into),
            row_currency: crate::column_types::row_currency::RowCurrency::None,
            currency_sql: None,
        }
    }

    #[sqlx::test(migrations = false)]
    async fn money_labels_use_the_padded_amount(pool: PgPool) {
        // A temporary table lives on one connection.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        sqlx::query("CREATE TEMP TABLE money_labels (id BIGINT, label TEXT, total NUMERIC, deleted BOOLEAN DEFAULT FALSE)")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO money_labels (id, label, total) VALUES (1, 'Invoice', 10.5)")
            .execute(&pool)
            .await
            .unwrap();
        let link = LinkTarget {
            link_name: "1".into(),
            display_name: "Invoice".into(),
            target_id: 0,
            target_schema: "pg_temp".into(),
            target_table: "money_labels".into(),
            read_source: "money_labels".into(),
            display_columns: vec![
                column("label", FieldType::Text, None),
                column("total", FieldType::Money, Some("EUR")),
            ],
            columns: Vec::new(),
        };
        let display = link.display_columns.as_slice();
        assert_eq!(
            resolve_label(&pool, &link, display, None, "Invoice 10.50", None)
                .await
                .unwrap(),
            1
        );
        assert!(
            resolve_label(&pool, &link, display, None, "Invoice 10.5", None)
                .await
                .is_err()
        );
        // One chosen column is matched alone, in the same spelling.
        assert_eq!(
            resolve_label(&pool, &link, &display[..1], Some("label"), "Invoice", None)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            resolve_label(&pool, &link, &display[1..], Some("total"), "10.50", None)
                .await
                .unwrap(),
            1
        );
        assert!(
            resolve_label(&pool, &link, &display[..1], Some("label"), "Invoice 10.50", None)
                .await
                .is_err()
        );
        pool.close().await;
    }

    #[sqlx::test(migrations = false)]
    async fn temporal_labels_use_canonical_values(pool: PgPool) {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*pool.connect_options()).clone())
            .await
            .unwrap();
        sqlx::query("SET DateStyle TO 'SQL, DMY'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("SET TIME ZONE 'Pacific/Honolulu'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TEMP TABLE temporal_labels (id BIGINT, label TEXT, day DATE, moment TIMESTAMPTZ, deleted BOOLEAN DEFAULT FALSE)")
            .execute(&pool).await.unwrap();
        let day: jiff::civil::Date = "2024-02-29".parse().unwrap();
        let moment: jiff::Timestamp = "2026-03-29T03:30:00.123456+02:00".parse().unwrap();
        sqlx::query(
            "INSERT INTO temporal_labels (id, label, day, moment) VALUES (1, 'Receipt', $1, $2)",
        )
        .bind(jiff_sqlx::Date::from(day))
        .bind(jiff_sqlx::Timestamp::from(moment))
        .execute(&pool)
        .await
        .unwrap();
        let link = LinkTarget {
            link_name: "1".into(),
            display_name: "Document".into(),
            target_id: 0,
            target_schema: "pg_temp".into(),
            target_table: "temporal_labels".into(),
            read_source: "temporal_labels".into(),
            display_columns: vec![
                column("label", FieldType::Text, None),
                column("day", FieldType::Date, None),
                column("moment", FieldType::Instant(common::field_type::FieldPrecision::new(6).unwrap()), None),
            ],
            columns: Vec::new(),
        };
        let display = link.display_columns.as_slice();
        let label = "Receipt 2024-02-29 2026-03-29T01:30:00.123456Z";
        assert_eq!(resolve_label(&pool, &link, display, None, label, None).await.unwrap(), 1);
        assert!(
            resolve_label(&pool, &link, display, None, "Receipt 29/02/2024", None)
                .await
                .is_err()
        );
        sqlx::query("INSERT INTO temporal_labels SELECT 2, label, day, moment, FALSE FROM temporal_labels WHERE id = 1")
            .execute(&pool).await.unwrap();
        assert!(
            resolve_label(&pool, &link, display, None, label, None)
                .await
                .unwrap_err()
                .message()
                .contains("more than one row")
        );
        pool.close().await;
    }
}
