use std::collections::HashMap;

use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source;

pub(super) async fn read(
    connection: &mut PgConnection,
    table_id: i64,
    row_id: i64,
    version: Option<i64>,
) -> Result<PhysicalRow<String>, Status> {
    if row_id <= 0 || version.is_some_and(|version| version <= 0) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-e0a47afbe306",
        ));
    }
    let source = table_source::load(&mut *connection, table_id).await?;
    let query = format!(
        "SELECT field.key, field.value
         FROM {} current_row
         LEFT JOIN table_row_archives archive ON archive.table_definition_id = $1
           AND archive.source_row_id = current_row.id AND archive.version_number = $3
         CROSS JOIN LATERAL jsonb_each_text(
             CASE WHEN $3::BIGINT IS NULL OR current_row.version = $3
                  THEN to_jsonb(current_row) ELSE archive.snapshot END
         ) field
         WHERE current_row.id = $2
           AND (($3::BIGINT IS NULL AND current_row.deleted = FALSE)
                OR ($3 IS NOT NULL AND (current_row.version = $3 OR archive.id IS NOT NULL)))",
        source.read_sql(),
    );
    let fields = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(table_id)
        .bind(row_id)
        .bind(version)
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
    if fields.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-67e319aa1d49",
        ));
    }
    let values = fields
        .iter()
        .map(|row| {
            Ok((
                row.try_get::<String, _>("key")
                    .map_err(crate::error::internal)?,
                row.try_get::<Option<String>, _>("value")
                    .map_err(crate::error::internal)?
                    .unwrap_or_default(),
            ))
        })
        .collect::<Result<HashMap<_, _>, Status>>()?;
    if values.get("deleted").is_some_and(|value| value == "true") {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-2f259ec72964",
        ));
    }
    Ok(PhysicalRow::from_storage(values))
}

pub(super) fn text<'a>(row: &'a PhysicalRow<String>, physical: &str) -> Result<&'a str, Status> {
    row.get(physical)
        .map(String::as_str)
        .ok_or_else(|| Status::data_loss(format!("Pricing field '{physical}' is missing")))
}

pub(super) fn id(row: &PhysicalRow<String>, physical: &str) -> Result<i64, Status> {
    text(row, physical)?
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-cee279334ce0",
                &[("v0", format!("{}", physical))],
            )
        })
}

pub(super) fn optional_id(
    row: &PhysicalRow<String>,
    physical: &str,
) -> Result<Option<i64>, Status> {
    match row.get(physical).map(String::as_str) {
        None | Some("") => Ok(None),
        Some(_) => id(row, physical).map(Some),
    }
}
