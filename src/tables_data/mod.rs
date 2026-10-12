// src/tables_data/mod.rs

pub mod changes;
mod direct_navigation;
pub mod grpc;
pub mod idempotency_cleanup;
pub(crate) mod import;
pub(crate) mod navigation_index;
pub(crate) mod operations;
pub(crate) mod retry;
pub(crate) mod status;

pub use operations::{
    archive_table_data, delete_table_data, get_adjacent_table_data, get_last_table_data,
    get_last_table_data_for_timezone, get_table_data, get_table_data_by_position,
    get_table_data_by_position_for_timezone, get_table_data_count, get_table_data_for_timezone,
    get_table_data_for_timezone_with_link_access, get_table_data_version_for_timezone,
    post_table_data, post_table_data_for_timezone, post_table_data_idempotent_for_timezone,
    put_table_data, put_table_data_confirmed_for_actor_timezone,
    put_table_data_confirmed_for_timezone, put_table_data_for_actor_timezone,
    put_table_data_for_timezone, table_update_impact,
};

pub(crate) async fn source_record_ids(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<i64>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE {} ORDER BY id",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) async fn source_revisions(
    connection: &mut sqlx::PgConnection,
    table_id: i64,
) -> Result<Vec<(i64, i64, bool)>, tonic::Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table_id).await?;
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT id, row_revision, deleted FROM {} WHERE {} ORDER BY id",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)
}

pub(crate) enum SourceFieldKind {
    Text,
    Date,
    Instant,
}
pub(crate) enum SourceFieldValue {
    Text(String),
    Date(jiff::civil::Date),
    Instant(jiff::Timestamp),
}
pub(crate) struct SourceRecord {
    pub revision: i64,
    pub deleted: bool,
    pub fields: std::collections::HashMap<String, Option<SourceFieldValue>>,
}

pub(crate) async fn read_source_record(
    connection: &mut sqlx::PgConnection,
    table: i64,
    id: i64,
    fields: &[(String, SourceFieldKind)],
) -> Result<SourceRecord, tonic::Status> {
    use crate::catalog::shared::table_source::{self, quote};
    use sqlx::Row;
    let source = table_source::load(&mut *connection, table).await?;
    let mut select = vec!["row_revision".to_owned(), "deleted".to_owned()];
    for (physical, kind) in fields {
        let name = quote(physical);
        select.push(match kind {
            SourceFieldKind::Date | SourceFieldKind::Instant => name,
            SourceFieldKind::Text => format!("{name}::TEXT AS {name}"),
        });
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND {}",
        select.join(", "),
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .bind(id)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-3114a2544995",
            &[("v0", format!("{}", table)), ("v1", format!("{}", id))],
        )
    })?;
    let mut values = std::collections::HashMap::new();
    for (physical, kind) in fields {
        let value = match kind {
            SourceFieldKind::Date => row
                .try_get::<Option<jiff_sqlx::Date>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Date(value.to_jiff()))),
            SourceFieldKind::Instant => row
                .try_get::<Option<jiff_sqlx::Timestamp>, _>(physical.as_str())
                .map(|value| value.map(|value| SourceFieldValue::Instant(value.to_jiff()))),
            SourceFieldKind::Text => row
                .try_get::<Option<String>, _>(physical.as_str())
                .map(|value| value.map(SourceFieldValue::Text)),
        }
        .map_err(crate::error::internal)?;
        values.insert(physical.clone(), value);
    }
    Ok(SourceRecord {
        revision: row
            .try_get("row_revision")
            .map_err(crate::error::internal)?,
        deleted: row.try_get("deleted").map_err(crate::error::internal)?,
        fields: values,
    })
}
