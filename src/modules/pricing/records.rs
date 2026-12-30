use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_source;
use crate::catalog::shared::typed_column::LinkColumn;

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
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection,
        table_id,
        &[],
    )
    .await
    .map_err(crate::error::internal)?;
    let extra = crate::tables_data::source_extra_columns(&mut *connection, table_id).await?;
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut *connection, table_id, &columns).await?;
    let query = format!(
        "SELECT {}, current_row.version AS current_version
         FROM {} current_row
         LEFT JOIN table_row_versions archive ON archive.table_definition_id = $1
           AND archive.source_row_id = current_row.id AND archive.version_number = $3
         WHERE current_row.id = $2
           AND (($3::BIGINT IS NULL AND current_row.deleted = FALSE)
                OR ($3 IS NOT NULL AND (current_row.version = $3 OR archive.id IS NOT NULL)))",
        crate::tables_data::source_string_select(&columns, &extra, "current_row", &sources)?,
        source.read_sql(),
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(table_id)
        .bind(row_id)
        .bind(version)
        .fetch_optional(&mut *connection)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-67e319aa1d49"))?;
    let current_version: i64 = row
        .try_get("current_version")
        .map_err(crate::error::internal)?;
    let values = if version.is_none_or(|version| version == current_version) {
        let row = crate::tables_data::source_row_strings(&row, &columns, &extra)?;
        if row.get("deleted").is_some_and(|value| value == "true") {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-2f259ec72964",
            ));
        }
        return Ok(row);
    } else {
        let query = format!(
            "SELECT {} FROM table_row_versions archive
             CROSS JOIN LATERAL {} restored
             WHERE archive.table_definition_id = $1 AND archive.source_row_id = $2 AND archive.version_number = $3",
            crate::tables_data::source_string_select(&columns, &extra, "restored", &sources)?,
            source.snapshot_sql("archive.snapshot"),
        );
        let archived = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(table_id)
            .bind(row_id)
            .bind(version)
            .fetch_one(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        crate::tables_data::source_row_strings(&archived, &columns, &extra)?
    };
    if values.get("deleted").is_some_and(|value| value == "true") {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-2f259ec72964",
        ));
    }
    Ok(values)
}

/// Decode through the captured type and column identity, like the form reader.
/// In particular, a deleted or changed policy is never re-read for an old binding.
pub(super) async fn accepted(
    connection: &mut PgConnection,
    pin: &crate::tables_data::operations::link_positions::LinkPosition,
) -> Result<PhysicalRow<String>, Status> {
    let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *connection, pin.table, &[],
    ).await.map_err(crate::error::internal)?;
    let mut values = PhysicalRow::from_storage(Default::default());
    for column in columns {
        if let Some(cell) = pin.cells.get(&column.physical_name) {
            values.insert(column.physical_name.clone(), cell.read(&column)?.to_string());
        }
    }
    values.insert("id".into(), pin.id.to_string());
    values.insert("version".into(), pin.version.to_string());
    values.insert("row_revision".into(), pin.revision.to_string());
    Ok(values)
}

pub(super) async fn read_link_target(
    connection: &mut PgConnection,
    row: &PhysicalRow<String>,
    link: &LinkColumn,
) -> Result<Option<PhysicalRow<String>>, Status> {
    let Some(row_id) = optional_id(row, link.physical())? else {
        return Ok(None);
    };
    let version_column = link.version_column().ok_or_else(|| {
        crate::i18n::status(tonic::Code::DataLoss, "server-f055af7a4c94")
    })?;
    let version = id(row, version_column)?;
    if let Some(source) = optional_id(row, "id")?
        && let Some(pin) = crate::tables_data::operations::link_positions::referenced_position(
            connection, link.table_id(), source, 0, version_column,
        ).await?
        && pin.id == row_id && pin.version == version && pin.table == link.target_table_id()
    {
        return accepted(connection, &pin).await.map(Some);
    }
    // A new selection in a preview has not been persisted yet. LOOKUPs
    // also resolve the live target, even if their baseline is much older.
    read(connection, link.target_table_id(), row_id, None)
        .await
        .map(Some)
}

pub(super) fn text<'a>(row: &'a PhysicalRow<String>, physical: &str) -> Result<&'a str, Status> {
    row.get(physical)
        .map(String::as_str)
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::DataLoss,
            "server-template-0e6012f4dc03",
            &[("v0", format!("{}", physical))],
        ))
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
