use std::collections::BTreeSet;

use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, ArchiveTableDataResponse,
    TableUpdateImpactRequest, TableUpdateImpactResponse,
};
use jiff::Timestamp;
use serde_json::Value;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction, postgres::PgArguments};
use tonic::Status;
use uuid::Uuid;
use crate::search::{SearchIndexOperation, enqueue_search_index_job};

use crate::catalog::shared::table_resolution::{
    GLOBAL_SCHEMA_NAME, ResolvedTable, require_data_scope, resolve_visible_table,
};

pub async fn table_update_impact(
    db_pool: &PgPool,
    request: TableUpdateImpactRequest,
) -> Result<TableUpdateImpactResponse, Status> {
    let mut tx = db_pool.begin().await.map_err(internal("start impact transaction"))?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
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
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, target.table_definition_id).await?;
    if source.storage.is_some() {
        if source.history() != crate::catalog::module_tables::table_spec::HistoryPolicy::ManagedVersions {
            return Err(Status::failed_precondition("Managed versioning is not enabled for this table"));
        }
        if let Some(message) = crate::capabilities::registry().system_table_policy(&target.table_name)
            .and_then(|policy| policy.write_error) {
            return Err(Status::failed_precondition(message));
        }
    } else {
        crate::catalog::shared::system_table::reject_system_table_by_id(db_pool, target.table_definition_id).await?;
    }
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let snapshot_sql = format!(
        "SELECT to_jsonb(current_row) AS snapshot, row_revision, version FROM {qualified_table} current_row \
         WHERE id = $1 AND deleted = FALSE AND {scope} FOR UPDATE"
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
    let mut snapshot: Value = row.try_get("snapshot").map_err(row_error)?;
    if let Some(storage) = &source.storage {
        let values = snapshot.as_object_mut().ok_or_else(|| crate::error::internal("Archive snapshot is not a row"))?;
        values.retain(|physical, _| {
            matches!(physical.as_str(), "id" | "deleted" | "row_revision" | "version" | "created_at")
                || storage.columns.iter().any(|column| column.physical_name == *physical)
                || storage.links.iter().any(|link| link.version_column == *physical)
        });
    }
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
        "UPDATE {qualified_table} SET version = version + 1 WHERE id = $1 AND {scope} RETURNING version, row_revision"
    );
    let advanced = sqlx::query(sqlx::AssertSqlSafe(advance_sql))
        .bind(request.id)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal("advance row version"))?;
    let current_version: i64 = advanced.try_get("version").map_err(row_error)?;
    let new_revision: i64 = advanced.try_get("row_revision").map_err(row_error)?;
    if source.storage.is_none() {
        enqueue_search_index_job(
            &mut tx,
            &target.schema_name,
            &target.table_name,
            request.id,
            SearchIndexOperation::Upsert,
        )
        .await
        .map_err(internal("enqueue archived row for search indexing"))?;
    }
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

pub async fn row_version_has_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    Ok(!profiles_using_version(tx, target, row_id, version).await?.is_empty())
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
    read_source: String,
    source_is_global: bool,
    link_column: String,
    version_column: String,
    has_linked_values: bool,
}

pub(crate) async fn require_archive_for_linked_values(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<(), Status> {
    require_archive_for_linked_table(tx, target.table_definition_id, row_id, version).await
}

pub(crate) async fn require_archive_for_linked_table(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    row_id: i64,
    version: i64,
) -> Result<(), Status> {
    let links = load_incoming_links(tx, table_definition_id).await?;
    for link in links.into_iter().filter(|link| link.has_linked_values) {
        let sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {} referencing_rows WHERE {} = $1 AND {} = $2)",
            link.read_source,
            quote(&link.link_column),
            quote(&link.version_column),
        );
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql))
            .bind(row_id)
            .bind(version)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("check stored linked values"))?
        {
            return Err(Status::failed_precondition(
                "This row version supplies stored linked values; archive it before editing",
            ));
        }
    }
    Ok(())
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query(
        r#"SELECT source_schema.name AS schema_name, source.table_name, source.schema_id, binding.storage,
                  source.is_global, source_column.physical_name, link.version_column_name,
                  EXISTS (SELECT 1 FROM table_definition_link_projections projection
                          WHERE projection.link_column_id = link.column_id) AS has_linked_values
           FROM table_definition_links link
           JOIN table_definitions source ON source.id = link.source_table_id
           JOIN schemas source_schema ON source_schema.id = source.schema_id
           LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = source.id
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           WHERE link.linked_table_id = $1"#,
    )
    .bind(target_table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("load incoming links"))?;
    rows.into_iter().map(|row| Ok(IncomingLink {
        schema: row.try_get("schema_name").map_err(row_error)?,
        read_source: crate::catalog::shared::table_source::from_metadata(
            row.try_get("schema_id").map_err(row_error)?,
            row.try_get("schema_name").map_err(row_error)?,
            row.try_get("table_name").map_err(row_error)?,
            row.try_get("storage").map_err(row_error)?,
        )?.read_sql(),
        source_is_global: row.try_get("is_global").map_err(row_error)?,
        link_column: row.try_get("physical_name").map_err(row_error)?,
        version_column: row.try_get("version_column_name").map_err(row_error)?,
        has_linked_values: row.try_get("has_linked_values").map_err(row_error)?,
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
            "EXISTS (SELECT 1 FROM {} referencing_rows WHERE {} = $1 AND {} = $2 AND deleted = FALSE)",
            link.read_source,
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
    let source = crate::catalog::shared::table_source::load(&mut **tx, target.table_definition_id).await?;
    let sql = format!(
        "SELECT version FROM {} current_source WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
        source.read_sql(),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("load row version"))?
        .ok_or_else(|| Status::not_found("Row not found"))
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
