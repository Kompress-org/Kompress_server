//! Invoice sources in the database, by table and column identity.

use std::collections::{BTreeMap, HashMap};

use invoice_calculation::{Field, Section};
use sqlx::PgConnection;
use tonic::Status;

use super::mapping::{Binding, ColumnBinding, InvoiceSource, Tables};

pub(super) async fn save(
    connection: &mut PgConnection,
    schema_id: i64,
    source: &InvoiceSource,
) -> Result<(), Status> {
    let id = sqlx::query_scalar!(
        "INSERT INTO einvoicing_sources (schema_id, table_id, line_table_id, line_link_column_id)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (table_id) DO UPDATE
         SET line_table_id = excluded.line_table_id, line_link_column_id = excluded.line_link_column_id, updated_at = now()
         RETURNING id",
        schema_id,
        source.table.id,
        source.line_table.id,
        source.line_link.id,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query!("DELETE FROM einvoicing_source_fields WHERE source_id = $1", id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
    for ((section, field), binding) in &source.fields {
        let (constant, column) = match binding {
            Binding::Constant(value) => (Some(value.as_str()), None),
            Binding::Column(column) => (None, Some(column)),
        };
        let field_id = sqlx::query_scalar!(
            "INSERT INTO einvoicing_source_fields (source_id, section, field, constant, column_id, link_column_id)
             VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
            id,
            section.name(),
            field.name(),
            constant,
            column.map(|binding| binding.column.id),
            column.and_then(|binding| binding.link.as_ref()).map(|link| link.id),
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let translations = column.map_or(&[][..], |binding| &binding.translations);
        for (ordinal, (from, to)) in translations.iter().enumerate() {
            sqlx::query!(
                "INSERT INTO einvoicing_source_translations (field_id, ordinal, source_value, invoice_value)
                 VALUES ($1, $2, $3, $4)",
                field_id,
                ordinal as i32,
                from,
                to,
            )
            .execute(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        }
    }
    Ok(())
}

/// The sources of a profile, or only the one of `table_id`, by table name.
pub(super) async fn load(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: Option<i64>,
) -> Result<Vec<InvoiceSource>, Status> {
    let rows = sqlx::query!(
        "SELECT source.id, source.table_id, source.line_table_id, source.line_link_column_id
         FROM einvoicing_sources source
         JOIN table_definitions table_meta ON table_meta.id = source.table_id AND table_meta.deleted = FALSE
         WHERE source.schema_id = $1 AND ($2::BIGINT IS NULL OR source.table_id = $2)
         ORDER BY table_meta.table_name",
        schema_id,
        table_id,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    let ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    let mut translations = HashMap::<i64, Vec<(String, String)>>::new();
    for row in sqlx::query!(
        "SELECT translation.field_id, translation.source_value, translation.invoice_value
         FROM einvoicing_source_translations translation
         JOIN einvoicing_source_fields field ON field.id = translation.field_id
         WHERE field.source_id = ANY($1)
         ORDER BY translation.field_id, translation.ordinal",
        &ids,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    {
        translations.entry(row.field_id).or_default().push((row.source_value, row.invoice_value));
    }
    let mut fields = HashMap::<i64, Vec<_>>::new();
    for row in sqlx::query!(
        r#"SELECT field.id AS "id!", field.source_id AS "source_id!", field.section AS "section!", field.field AS "field!",
                  field.constant, field.column_id, field.link_column_id, column_meta.table_definition_id AS "column_table_id?"
           FROM einvoicing_source_fields field
           LEFT JOIN table_definition_columns column_meta ON column_meta.id = field.column_id
           WHERE field.source_id = ANY($1)"#,
        &ids,
    )
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    {
        fields.entry(row.source_id).or_default().push(row);
    }

    let mut tables = Tables::default();
    let mut sources = Vec::with_capacity(rows.len());
    for row in rows {
        let mut bindings = BTreeMap::new();
        for field in fields.remove(&row.id).unwrap_or_default() {
            let unknown = || crate::error::internal(format!("Unknown invoice field '{}'", field.field));
            let section = Section::parse(&field.section).ok_or_else(unknown)?;
            let name = Field::parse(&field.field).ok_or_else(unknown)?;
            let scope = if section == Section::Line { row.line_table_id } else { row.table_id };
            let binding = match (field.constant, field.column_id, field.column_table_id) {
                (Some(value), None, None) => Binding::Constant(value),
                (None, Some(column), Some(table)) => Binding::Column(ColumnBinding {
                    link: match field.link_column_id {
                        Some(link) => Some(tables.column(connection, scope, link).await?),
                        None => None,
                    },
                    column: tables.column(connection, table, column).await?,
                    translations: translations.remove(&field.id).unwrap_or_default(),
                }),
                _ => return Err(crate::error::internal("Stored invoice field has no single source")),
            };
            bindings.insert((section, name), binding);
        }
        sources.push(InvoiceSource {
            table: tables.table(connection, row.table_id).await?,
            line_table: tables.table(connection, row.line_table_id).await?,
            line_link: tables.column(connection, row.line_table_id, row.line_link_column_id).await?,
            fields: bindings,
        });
    }
    Ok(sources)
}

pub(super) async fn delete(connection: &mut PgConnection, table_id: i64) -> Result<bool, Status> {
    let deleted = sqlx::query!("DELETE FROM einvoicing_sources WHERE table_id = $1", table_id)
        .execute(connection)
        .await
        .map_err(crate::error::internal)?;
    Ok(deleted.rows_affected() > 0)
}

pub(crate) async fn exist(connection: &mut PgConnection, schema_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM einvoicing_sources WHERE schema_id = $1) AS "exists!""#,
        schema_id,
    )
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

/// Whether deleting the table would break a source.
pub(crate) async fn uses_table(connection: &mut PgConnection, table_id: i64) -> Result<bool, Status> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM einvoicing_sources WHERE table_id = $1 OR line_table_id = $1) AS "exists!""#,
        table_id,
    )
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

/// The columns of a table that sources read or follow.
pub(crate) async fn used_columns(connection: &mut PgConnection, table_id: i64) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar!(
        "SELECT column_meta.id FROM table_definition_columns column_meta
         WHERE column_meta.table_definition_id = $1
           AND (EXISTS (SELECT 1 FROM einvoicing_sources source WHERE source.line_link_column_id = column_meta.id)
             OR EXISTS (SELECT 1 FROM einvoicing_source_fields field WHERE field.column_id = column_meta.id)
             OR EXISTS (SELECT 1 FROM einvoicing_source_fields field WHERE field.link_column_id = column_meta.id))
         ORDER BY column_meta.id",
        table_id,
    )
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}
