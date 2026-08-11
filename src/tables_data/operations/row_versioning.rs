use std::collections::{BTreeSet, HashMap};

use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, ArchiveTableDataResponse,
    TableUpdateImpactRequest, TableUpdateImpactResponse,
};
use jiff::Timestamp;
use prost_types::{value::Kind, Value as ProtoValue};
use serde_json::Value;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction, postgres::PgArguments};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::table_resolution::{
    GLOBAL_SCHEMA_NAME, ResolvedTable, require_profile, resolve_visible_table,
};

pub async fn table_update_impact(
    db_pool: &PgPool,
    request: TableUpdateImpactRequest,
) -> Result<TableUpdateImpactResponse, Status> {
    let mut tx = db_pool.begin().await.map_err(internal("start impact transaction"))?;
    require_profile(&mut *tx, &request.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let version = current_version(&mut tx, &target, request.id).await?;
    let profiles = profiles_using_version(&mut tx, &target, request.id, version).await?;
    Ok(TableUpdateImpactResponse {
        affected_profiles: profiles.into_iter().collect(),
    })
}

pub async fn archive_table_data(
    db_pool: &PgPool,
    request: ArchiveTableDataRequest,
    actor_id: Uuid,
) -> Result<ArchiveTableDataResponse, Status> {
    if request.expected_revision < 1 {
        return Err(Status::invalid_argument("Expected row revision must be positive"));
    }
    let mut tx = db_pool.begin().await.map_err(internal("start archive transaction"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(internal("isolate archive transaction"))?;
    require_profile(&mut *tx, &request.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let qualified_table = qualified(&target.schema_name, &request.table_name);
    let snapshot_sql = format!(
        "SELECT to_jsonb(current_row) AS snapshot, row_revision, version FROM {qualified_table} current_row \
         WHERE id = $1 AND deleted = FALSE FOR UPDATE"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(snapshot_sql))
        .bind(request.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("load row for archiving"))?
        .ok_or_else(|| Status::not_found("Row not found"))?;
    let revision: i64 = row.try_get("row_revision").map_err(row_error)?;
    if revision != request.expected_revision {
        return Err(super::row_stale_status(format!(
            "Row {} changed after it was loaded (loaded revision {}, current revision {}).",
            request.id, request.expected_revision, revision
        )));
    }
    let version: i64 = row.try_get("version").map_err(row_error)?;
    let snapshot: Value = row.try_get("snapshot").map_err(row_error)?;
    let archive = sqlx::query(
        r#"INSERT INTO table_row_archives
               (table_definition_id, source_row_id, version_number, source_row_revision, snapshot, archived_by)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (table_definition_id, source_row_id, version_number)
           DO NOTHING
           RETURNING archived_at"#,
    )
    .bind(target.table_definition_id)
    .bind(request.id)
    .bind(version)
    .bind(revision)
    .bind(snapshot)
    .bind(actor_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(internal("store row archive"))?
    .ok_or_else(|| Status::already_exists("This row version is already archived"))?;
    let archived_at: time::OffsetDateTime = archive.try_get("archived_at").map_err(row_error)?;
    let affected_profiles = profiles_using_version(&mut tx, &target, request.id, version).await?;
    let advance_sql = format!(
        "UPDATE {qualified_table} SET version = version + 1 WHERE id = $1 RETURNING version, row_revision"
    );
    let advanced = sqlx::query(sqlx::AssertSqlSafe(advance_sql))
        .bind(request.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal("advance row version"))?;
    let current_version: i64 = advanced.try_get("version").map_err(row_error)?;
    let new_revision: i64 = advanced.try_get("row_revision").map_err(row_error)?;
    tx.commit().await.map_err(internal("commit row archive"))?;
    Ok(ArchiveTableDataResponse {
        success: true,
        archived_version: version,
        archived_at: Timestamp::new(
            archived_at.unix_timestamp(),
            archived_at.nanosecond() as i32,
        )
        .map_err(|error| crate::error::internal(format!("Invalid archive timestamp: {error}")))?
        .to_string(),
        affected_profiles: affected_profiles.into_iter().collect(),
        current_version,
        row_revision: new_revision,
    })
}

pub async fn affected_profiles_for_put(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<Vec<String>, Status> {
    let links = load_incoming_links(tx, target.table_definition_id).await?;
    if links.is_empty() {
        return Ok(Vec::new());
    }
    Ok(profiles_using_incoming_links(tx, links, row_id, version)
        .await?
        .into_iter()
        .collect())
}

pub async fn row_has_current_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    let version = current_version(tx, target, row_id).await?;
    Ok(!profiles_using_version(tx, target, row_id, version).await?.is_empty())
}

pub async fn validate_link_values(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    data: &HashMap<String, ProtoValue>,
    _current_values: Option<&HashMap<String, String>>,
) -> Result<(), Status> {
    let links = load_links(tx, source_table_id).await?;
    for link in links {
        let Some(value) = data.get(&link.display_name) else { continue };
        let Some(row_id) = proto_i64(value, &link.display_name)? else { continue };
        let sql = format!(
            "SELECT id FROM {} WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
            qualified(&link.target_schema, &link.target_table),
        );
        if sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal("validate link"))?
            .is_none()
        {
            return Err(Status::failed_precondition(format!(
                "Link '{}' points to a missing row",
                link.display_name
            )));
        }
    }
    Ok(())
}

pub async fn link_version_writes(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    data: &HashMap<String, ProtoValue>,
    current_values: Option<&HashMap<String, String>>,
) -> Result<Vec<(String, Option<i64>)>, Status> {
    let mut writes = Vec::new();
    for link in load_links(tx, source_table_id).await? {
        let Some(value) = data.get(&link.display_name) else { continue };
        let target_row_id = proto_i64(value, &link.display_name)?;
        let unchanged = target_row_id.is_some_and(|id| {
            current_values
                .and_then(|values| values.get(&link.display_name))
                .and_then(|value| value.parse::<i64>().ok())
                == Some(id)
        });
        if unchanged {
            continue;
        }
        let target_version = match target_row_id {
            Some(id) => {
                let sql = format!(
                    "SELECT version FROM {} WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
                    qualified(&link.target_schema, &link.target_table),
                );
                Some(sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                    .bind(id)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(internal("load linked row version"))?)
            }
            None => None,
        };
        writes.push((link.version_column, target_version));
    }
    Ok(writes)
}

struct LinkMetadata {
    display_name: String,
    version_column: String,
    target_schema: String,
    target_table: String,
}

async fn load_links(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
) -> Result<Vec<LinkMetadata>, Status> {
    load_links_executor(&mut **tx, source_table_id).await
}

async fn load_links_executor<'e, E>(executor: E, source_table_id: i64) -> Result<Vec<LinkMetadata>, Status>
where
    E: sqlx::PgExecutor<'e>,
{
    let rows = sqlx::query(
        r#"SELECT source_column.display_name, source_column.physical_name,
                  link.version_column_name, target.table_name,
                  target_schema.name AS schema_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(source_table_id)
    .fetch_all(executor)
    .await
    .map_err(internal("load link definitions"))?;
    rows.into_iter().map(|row| Ok(LinkMetadata {
        display_name: row.try_get("display_name").map_err(row_error)?,
        version_column: row.try_get("version_column_name").map_err(row_error)?,
        target_schema: row.try_get("schema_name").map_err(row_error)?,
        target_table: row.try_get("table_name").map_err(row_error)?,
    })).collect()
}

async fn profiles_using_version(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<BTreeSet<String>, Status> {
    let links = load_incoming_links(tx, target.table_definition_id).await?;
    profiles_using_incoming_links(tx, links, row_id, version).await
}

struct IncomingLink {
    schema: String,
    table: String,
    source_is_global: bool,
    link_column: String,
    version_column: String,
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query(
        r#"SELECT source_schema.name AS schema_name, source.table_name,
                  source.is_global, source_column.physical_name, link.version_column_name
           FROM table_definition_links link
           JOIN table_definitions source ON source.id = link.source_table_id
           JOIN schemas source_schema ON source_schema.id = source.schema_id
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           WHERE link.linked_table_id = $1"#,
    )
    .bind(target_table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("load incoming links"))?;
    rows.into_iter().map(|row| Ok(IncomingLink {
        schema: row.try_get("schema_name").map_err(row_error)?,
        table: row.try_get("table_name").map_err(row_error)?,
        source_is_global: row.try_get("is_global").map_err(row_error)?,
        link_column: row.try_get("physical_name").map_err(row_error)?,
        version_column: row.try_get("version_column_name").map_err(row_error)?,
    })).collect()
}

async fn profiles_using_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    links: Vec<IncomingLink>,
    row_id: i64,
    version: i64,
) -> Result<BTreeSet<String>, Status> {
    if links.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut params = PgArguments::default();
    params.add(row_id).map_err(|error| {
        crate::error::internal(format!("Failed to bind referenced row id: {error}"))
    })?;
    params.add(version).map_err(|error| {
        crate::error::internal(format!("Failed to bind referenced row version: {error}"))
    })?;
    let has_global_source = links.iter().any(|link| link.source_is_global);
    if has_global_source {
        params.add(GLOBAL_SCHEMA_NAME).map_err(|error| {
            crate::error::internal(format!("Failed to bind global schema name: {error}"))
        })?;
    }
    let mut branches = Vec::with_capacity(links.len());
    let mut next_parameter = if has_global_source { 4 } else { 3 };
    for link in links {
        let reference_exists = format!(
            "EXISTS (SELECT 1 FROM {} WHERE {} = $1 AND {} = $2 AND deleted = FALSE)",
            qualified(&link.schema, &link.table),
            quote(&link.link_column),
            quote(&link.version_column),
        );
        if link.source_is_global {
            branches.push(format!(
                "SELECT name AS profile FROM schemas WHERE name <> $3 AND {reference_exists}"
            ));
        } else {
            params.add(link.schema).map_err(|error| {
                crate::error::internal(format!("Failed to bind referencing profile: {error}"))
            })?;
            branches.push(format!(
                "SELECT ${next_parameter}::TEXT AS profile WHERE {reference_exists}"
            ));
            next_parameter += 1;
        }
    }
    let sql = format!(
        "SELECT DISTINCT profile FROM ({}) incoming_references ORDER BY profile",
        branches.join(" UNION ALL "),
    );
    let profiles = sqlx::query_scalar_with::<_, String, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("check incoming links"))?;
    Ok(profiles.into_iter().collect())
}

async fn current_version(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<i64, Status> {
    let sql = format!(
        "SELECT version FROM {} WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
        qualified(&target.schema_name, &target.table_name),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("load row version"))?
        .ok_or_else(|| Status::not_found("Row not found"))
}

fn proto_i64(value: &ProtoValue, column: &str) -> Result<Option<i64>, Status> {
    match &value.kind {
        Some(Kind::NullValue(_)) | None => Ok(None),
        Some(Kind::NumberValue(value)) if value.fract() == 0.0 => Ok(Some(*value as i64)),
        Some(Kind::StringValue(value)) if value.trim().is_empty() => Ok(None),
        Some(Kind::StringValue(value)) => value.parse::<i64>().map(Some).map_err(|_| {
            Status::invalid_argument(format!("Link '{column}' must contain a row id"))
        }),
        _ => Err(Status::invalid_argument(format!("Link '{column}' must contain a row id"))),
    }
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote(schema), quote(table))
}

fn quote(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn internal(context: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("Failed to {context}: {error}"))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid archive row: {error}"))
}
