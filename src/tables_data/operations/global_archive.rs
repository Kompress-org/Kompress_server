use std::collections::BTreeSet;

use common::proto::komp_ac::tables_data::{
    ArchiveGlobalTableDataRequest, ArchiveGlobalTableDataResponse,
    GlobalTableUpdateImpactRequest, GlobalTableUpdateImpactResponse,
};
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;
use prost_types::{Value as ProtoValue, value::Kind};

use crate::catalog::table_resolution::{ResolvedTable, require_profile, resolve_visible_table};

pub async fn global_update_impact(
    db_pool: &PgPool,
    request: GlobalTableUpdateImpactRequest,
) -> Result<GlobalTableUpdateImpactResponse, Status> {
    let mut tx = db_pool.begin().await.map_err(internal("start impact transaction"))?;
    require_profile(&mut *tx, &request.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    require_global(&target)?;
    let current_version = current_version(&mut tx, target.table_definition_id, request.id).await?;
    let profiles = profiles_using_version(
        &mut tx,
        target.table_definition_id,
        request.id,
        current_version,
        &request.profile_name,
    ).await?;
    Ok(GlobalTableUpdateImpactResponse {
        affected_profiles: profiles.into_iter().collect(),
    })
}

pub async fn archive_global_table_data(
    db_pool: &PgPool,
    request: ArchiveGlobalTableDataRequest,
    actor_id: Uuid,
) -> Result<ArchiveGlobalTableDataResponse, Status> {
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
    require_global(&target)?;
    let qualified_table = qualified(&target.schema_name, &request.table_name);
    let snapshot_sql = format!(
        "SELECT to_jsonb(current_row) AS snapshot, row_revision FROM {qualified_table} current_row \
         WHERE id = $1 AND deleted = FALSE FOR UPDATE"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(snapshot_sql))
        .bind(request.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("load global row for archiving"))?
        .ok_or_else(|| Status::not_found("Global row not found"))?;
    let revision: i64 = row.try_get("row_revision").map_err(row_error)?;
    if revision != request.expected_revision {
        return Err(super::row_stale_status(format!(
            "Row {} changed after it was loaded (loaded revision {}, current revision {}).",
            request.id, request.expected_revision, revision
        )));
    }
    let version = current_version(&mut tx, target.table_definition_id, request.id).await?;
    let snapshot: Value = row.try_get("snapshot").map_err(row_error)?;
    let archive = sqlx::query(
        r#"INSERT INTO global_table_row_archives
               (table_definition_id, source_row_id, version_number, source_row_revision, snapshot, archived_by)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (table_definition_id, source_row_id, version_number)
           DO UPDATE SET snapshot = global_table_row_archives.snapshot
           RETURNING archived_at"#,
    )
    .bind(target.table_definition_id)
    .bind(request.id)
    .bind(version)
    .bind(revision)
    .bind(snapshot)
    .bind(actor_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(internal("store global row archive"))?;
    let archived_at: time::OffsetDateTime = archive.try_get("archived_at").map_err(row_error)?;
    let affected_profiles = profiles_using_version(
        &mut tx, target.table_definition_id, request.id, version, "",
    ).await?;
    sqlx::query(
        "UPDATE global_table_current_versions SET current_version = current_version + 1 \
         WHERE table_definition_id = $1 AND row_id = $2",
    )
    .bind(target.table_definition_id)
    .bind(request.id)
    .execute(&mut *tx)
    .await
    .map_err(internal("advance global row version"))?;
    sqlx::query(
        r#"INSERT INTO global_table_link_versions
           (source_table_definition_id, source_row_id, source_version, link_column_id,
            target_table_definition_id, target_row_id, target_version)
           SELECT source_table_definition_id, source_row_id, source_version + 1, link_column_id,
                  target_table_definition_id, target_row_id, target_version
           FROM global_table_link_versions
           WHERE source_table_definition_id = $1 AND source_row_id = $2 AND source_version = $3
           ON CONFLICT DO NOTHING"#,
    ).bind(target.table_definition_id).bind(request.id).bind(version)
      .execute(&mut *tx).await.map_err(internal("carry global links into new version"))?;
    let revision_sql = format!(
        "UPDATE {qualified_table} SET row_revision = row_revision + 1 WHERE id = $1 RETURNING row_revision"
    );
    let new_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(request.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal("advance global row revision"))?;

    tx.commit().await.map_err(internal("commit global row archive"))?;
    Ok(ArchiveGlobalTableDataResponse {
        success: true,
        archived_version: version,
        archived_at: Timestamp::new(
            archived_at.unix_timestamp(),
            archived_at.nanosecond() as i32,
        )
        .map_err(|error| crate::error::internal(format!("Invalid archive timestamp: {error}")))?
        .to_string(),
        affected_profiles: affected_profiles.into_iter().collect(),
        current_version: version + 1,
        row_revision: new_revision,
    })
}

pub async fn affected_profiles_for_put(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    selected_profile: &str,
) -> Result<Vec<String>, Status> {
    if !target.is_global {
        return Ok(Vec::new());
    }
    let version = current_version(tx, target.table_definition_id, row_id).await?;
    Ok(profiles_using_version(&mut **tx, target.table_definition_id, row_id, version, selected_profile)
        .await?
        .into_iter()
        .collect())
}

pub async fn global_row_has_current_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    if !target.is_global {
        return Ok(false);
    }
    let version = current_version(tx, target.table_definition_id, row_id).await?;
    Ok(sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM global_table_link_versions \
         WHERE target_table_definition_id = $1 AND target_row_id = $2 AND target_version = $3)",
    ).bind(target.table_definition_id).bind(row_id).bind(version)
      .fetch_one(&mut **tx).await.map_err(internal("check global row references"))?)
}

pub async fn validate_global_link_values(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    data: &std::collections::HashMap<String, ProtoValue>,
    _current_values: Option<&std::collections::HashMap<String, String>>,
) -> Result<(), Status> {
    let links = sqlx::query(
        r#"SELECT source_column.display_name, target.table_name, target_schema.name AS schema_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1 AND target.is_global = TRUE"#,
    )
    .bind(source_table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("load global link definitions"))?;
    for link in links {
        let column: String = link.try_get("display_name").map_err(row_error)?;
        let Some(value) = data.get(&column) else { continue };
        let Some(row_id) = proto_i64(value, &column)? else { continue };
        if row_id < 0 {
            return Err(Status::failed_precondition(format!(
                "Link '{column}' cannot select an archived global row"
            )));
        }
        let schema_name: String = link.try_get("schema_name").map_err(row_error)?;
        let table_name: String = link.try_get("table_name").map_err(row_error)?;
        let sql = format!(
            "SELECT id FROM {} WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
            qualified(&schema_name, &table_name),
        );
        let exists = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal("validate global link"))?
            .is_some();
        if !exists {
            return Err(Status::failed_precondition(format!(
                "Link '{column}' points to a missing global row"
            )));
        }
    }
    Ok(())
}

async fn profiles_using_version(
    executor: &mut sqlx::PgConnection,
    target_table_id: i64,
    row_id: i64,
    version: i64,
    selected_profile: &str,
) -> Result<BTreeSet<String>, Status> {
    let profiles = sqlx::query_scalar::<_, String>(
        r#"SELECT DISTINCT source_schema.name
           FROM global_table_link_versions versions
           JOIN table_definitions source
             ON source.id = versions.source_table_definition_id
           JOIN schemas source_schema ON source_schema.id = source.schema_id
           WHERE versions.target_table_definition_id = $1
             AND versions.target_row_id = $2
             AND versions.target_version = $3
             AND source_schema.name <> $4
             AND source.is_global = FALSE
           ORDER BY source_schema.name"#,
    ).bind(target_table_id).bind(row_id).bind(version).bind(selected_profile)
      .fetch_all(&mut *executor).await.map_err(internal("list profiles using global version"))?;
    Ok(profiles.into_iter().collect())
}

async fn current_version(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT current_version FROM global_table_current_versions \
         WHERE table_definition_id = $1 AND row_id = $2 FOR UPDATE",
    ).bind(table_definition_id).bind(row_id).fetch_optional(&mut **tx).await
      .map_err(internal("load global row version"))?
      .ok_or_else(|| crate::error::internal("Global row has no version metadata"))
}

pub async fn register_global_row(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<(), Status> {
    if target.is_global {
        sqlx::query(
            "INSERT INTO global_table_current_versions \
             (table_definition_id, row_id, current_version) VALUES ($1, $2, 1)",
        ).bind(target.table_definition_id).bind(row_id).execute(&mut **tx).await
          .map_err(internal("register global row version"))?;
    }
    Ok(())
}

pub async fn sync_global_link_versions(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    source_row_id: i64,
    data: &std::collections::HashMap<String, ProtoValue>,
) -> Result<(), Status> {
    let source_is_global = sqlx::query_scalar::<_, bool>(
        r#"SELECT definition.is_global
           FROM table_definitions definition
           JOIN schemas schema_definition ON schema_definition.id = definition.schema_id
           WHERE definition.id = $1"#,
    ).bind(source_table_id).fetch_one(&mut **tx).await
      .map_err(internal("load source table scope"))?;
    let source_version = if source_is_global {
        current_version(tx, source_table_id, source_row_id).await?
    } else {
        0
    };
    let links = sqlx::query(
        r#"SELECT link.column_id, link.linked_table_id, source_column.display_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1 AND target.is_global = TRUE"#,
    ).bind(source_table_id).fetch_all(&mut **tx).await
      .map_err(internal("load global links for versioning"))?;
    for link in links {
        let column_id: i64 = link.try_get("column_id").map_err(row_error)?;
        let target_table_id: i64 = link.try_get("linked_table_id").map_err(row_error)?;
        let column: String = link.try_get("display_name").map_err(row_error)?;
        let Some(value) = data.get(&column) else { continue };
        let Some(target_row_id) = proto_i64(value, &column)? else {
            sqlx::query(
                "DELETE FROM global_table_link_versions WHERE source_table_definition_id = $1 \
                 AND source_row_id = $2 AND source_version = $3 AND link_column_id = $4",
            ).bind(source_table_id).bind(source_row_id).bind(source_version).bind(column_id)
              .execute(&mut **tx).await.map_err(internal("clear global link version"))?;
            continue;
        };
        let existing_target = sqlx::query_scalar::<_, i64>(
            "SELECT target_row_id FROM global_table_link_versions \
             WHERE source_table_definition_id = $1 AND source_row_id = $2 \
               AND source_version = $3 AND link_column_id = $4",
        ).bind(source_table_id).bind(source_row_id).bind(source_version).bind(column_id)
          .fetch_optional(&mut **tx).await.map_err(internal("load stored global link version"))?;
        if existing_target == Some(target_row_id) {
            continue;
        }
        let version = current_version(tx, target_table_id, target_row_id).await?;
        sqlx::query(
            r#"INSERT INTO global_table_link_versions
               (source_table_definition_id, source_row_id, source_version, link_column_id,
                target_table_definition_id, target_row_id, target_version)
               VALUES ($1, $2, $3, $4, $5, $6, $7)
               ON CONFLICT (source_table_definition_id, source_row_id, source_version, link_column_id)
               DO UPDATE SET target_table_definition_id = EXCLUDED.target_table_definition_id,
                             target_row_id = EXCLUDED.target_row_id,
                             target_version = EXCLUDED.target_version"#,
        ).bind(source_table_id).bind(source_row_id).bind(source_version).bind(column_id)
          .bind(target_table_id).bind(target_row_id).bind(version)
          .execute(&mut **tx).await.map_err(internal("store global link version"))?;
    }
    Ok(())
}

pub async fn link_versions_for_row(
    db_pool: &PgPool,
    source_table_id: i64,
    source_row_id: i64,
    source_version: i64,
) -> Result<std::collections::HashMap<String, i64>, Status> {
    let rows = sqlx::query(
        r#"SELECT column_mapping.display_name, versions.target_version
           FROM global_table_link_versions versions
           JOIN table_definition_columns column_mapping ON column_mapping.id = versions.link_column_id
           WHERE versions.source_table_definition_id = $1 AND versions.source_row_id = $2
             AND versions.source_version = $3"#,
    ).bind(source_table_id).bind(source_row_id).bind(source_version).fetch_all(db_pool).await
      .map_err(internal("load link versions"))?;
    rows.into_iter().map(|row| Ok((
        row.try_get("display_name").map_err(row_error)?,
        row.try_get("target_version").map_err(row_error)?,
    ))).collect()
}

fn require_global(target: &ResolvedTable) -> Result<(), Status> {
    if target.is_global {
        Ok(())
    } else {
        Err(Status::failed_precondition("Only global table rows can be archived"))
    }
}

fn proto_i64(value: &ProtoValue, column: &str) -> Result<Option<i64>, Status> {
    match &value.kind {
        Some(Kind::NullValue(_)) | None => Ok(None),
        Some(Kind::NumberValue(value)) if value.fract() == 0.0 => Ok(Some(*value as i64)),
        Some(Kind::StringValue(value)) if value.trim().is_empty() => Ok(None),
        Some(Kind::StringValue(value)) => value.parse::<i64>().map(Some).map_err(|_| {
            Status::invalid_argument(format!("Link '{column}' must contain a row id"))
        }),
        _ => Err(Status::invalid_argument(format!(
            "Link '{column}' must contain a row id"
        ))),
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
    crate::error::internal(format!("Invalid global archive row: {error}"))
}
