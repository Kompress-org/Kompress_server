// src/tables_data/mod.rs

pub mod grpc;
pub mod changes;
pub mod idempotency_cleanup;
pub(crate) mod import;
pub(crate) mod navigation_index;
mod direct_navigation;
pub(crate) mod operations;
pub(crate) mod retry;
pub(crate) mod status;

pub use operations::{
    archive_table_data, delete_table_data, get_adjacent_table_data, get_last_table_data,
    get_last_table_data_for_timezone, get_table_data, get_table_data_by_position,
    get_table_data_by_position_for_timezone, get_table_data_count, get_table_data_for_timezone,
    get_table_data_for_timezone_with_link_access, get_table_data_version_for_timezone,
    post_table_data, post_table_data_for_timezone, post_table_data_idempotent_for_timezone,
    put_table_data,
    put_table_data_confirmed_for_actor_timezone, put_table_data_confirmed_for_timezone,
    put_table_data_for_actor_timezone, put_table_data_for_timezone, table_update_impact,
};


pub(crate) async fn source_record_ids(
    connection: &mut sqlx::PgConnection, table_id: i64,
) -> Result<Vec<i64>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE {} ORDER BY id", source.physical_relation(), source.scope_predicate(),
    ))).fetch_all(connection).await.map_err(crate::error::internal)
}


pub(crate) async fn source_revisions(
    connection: &mut sqlx::PgConnection, table_id: i64,
) -> Result<Vec<(i64, i64, bool)>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, row_revision, deleted FROM {} WHERE {} ORDER BY id", source.physical_relation(), source.scope_predicate(),
    ))).fetch_all(connection).await.map_err(crate::error::internal)
}


pub(crate) enum SourceFieldKind { Text, Date, Instant }
pub(crate) enum SourceFieldValue { Text(String), Date(jiff::civil::Date), Instant(jiff::Timestamp) }
pub(crate) struct SourceRecord {
    pub revision: i64,
    pub deleted: bool,
    pub fields: std::collections::HashMap<String, Option<SourceFieldValue>>,
}

pub(crate) async fn read_source_record(
    connection: &mut sqlx::PgConnection, table: i64, id: i64, fields: &[(String, SourceFieldKind)],
) -> Result<SourceRecord, tonic::Status> {
    use sqlx::Row;
    use crate::catalog::shared::table_source::{self, quote};
    let source = table_source::load(&mut *connection, table).await?;
    let mut select = vec!["row_revision".to_owned(), "deleted".to_owned()];
    for (physical, kind) in fields {
        let name = quote(physical);
        select.push(match kind { SourceFieldKind::Date | SourceFieldKind::Instant => name, SourceFieldKind::Text => format!("{name}::TEXT AS {name}") });
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {}", select.join(", "), source.physical_relation(), source.scope_predicate(),
    ))).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::NotFound, "server-template-3114a2544995", &[("v0", format!("{}", table)), ("v1", format!("{}", id))]))?;
    let mut values = std::collections::HashMap::new();
    for (physical, kind) in fields {
        let value = match kind {
            SourceFieldKind::Date => row.try_get::<Option<jiff_sqlx::Date>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Date(value.to_jiff()))),
            SourceFieldKind::Instant => row.try_get::<Option<jiff_sqlx::Timestamp>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Instant(value.to_jiff()))),
            SourceFieldKind::Text => row.try_get::<Option<String>, _>(physical.as_str()).map(|value| value.map(SourceFieldValue::Text)),
        }.map_err(crate::error::internal)?;
        values.insert(physical.clone(), value);
    }
    Ok(SourceRecord { revision: row.try_get("row_revision").map_err(crate::error::internal)?,
        deleted: row.try_get("deleted").map_err(crate::error::internal)?, fields: values })
}


pub(crate) fn source_string_select(columns: &[crate::catalog::shared::column_mapping::TableColumnMapping], alias: &str) -> String {
    let mut fields = vec![format!("{alias}.id::TEXT AS id"), format!("{alias}.deleted::TEXT AS deleted"),
        format!("{alias}.row_revision::TEXT AS row_revision"), format!("{alias}.version::TEXT AS version"),
        format!("{alias}.created_at AS created_at")];
    for column in columns {
        if common::system_column::is_internal_column(&column.physical_name) { continue; }
        let name = crate::catalog::shared::table_source::quote(&column.physical_name);
        fields.push(if crate::column_types::temporal::TemporalType::parse(&column.field_type).is_ok() {
            format!("{alias}.{name} AS {name}")
        } else { format!("{alias}.{name}::TEXT AS {name}") });
    }
    fields.join(", ")
}

pub(crate) fn source_row_strings(row: &sqlx::postgres::PgRow, columns: &[crate::catalog::shared::column_mapping::TableColumnMapping])
    -> Result<crate::catalog::shared::row_data::PhysicalRow<String>, tonic::Status> {
    use sqlx::Row;
    let mut values = std::collections::HashMap::new();
    for name in ["id", "deleted", "row_revision", "version"] {
        values.insert(name.to_owned(), row.try_get::<String, _>(name).map_err(crate::error::internal)?);
    }
    values.insert("created_at".to_owned(), crate::column_types::temporal::read_temporal_text(row, "created_at",
        crate::column_types::temporal::TemporalType::parse("instant")?)?);
    for column in columns {
        if common::system_column::is_internal_column(&column.physical_name) { continue; }
        let text = if let Ok(kind) = crate::column_types::temporal::TemporalType::parse(&column.field_type) {
            crate::column_types::temporal::read_temporal_text(row, &column.physical_name, kind)?
        } else { row.try_get::<Option<String>, _>(column.physical_name.as_str()).map_err(crate::error::internal)?.unwrap_or_default() };
        values.insert(column.physical_name.clone(), text);
    }
    Ok(crate::catalog::shared::row_data::PhysicalRow::from_storage(values))
}
