use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::BTreeSet;

use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use common::proto::komp_ac::tables_data::{
    ArchiveTableDataRequest, ArchiveTableDataResponse, TableUpdateImpactRequest,
    TableUpdateImpactResponse,
};
use serde_json::Value;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction, postgres::PgArguments};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::table_resolution::{
    GLOBAL_SCHEMA_NAME, ResolvedTable, require_data_scope, resolve_visible_table,
};

pub async fn table_update_impact(
    db_pool: &PgPool,
    request: TableUpdateImpactRequest,
) -> Result<TableUpdateImpactResponse, Status> {
    let mut tx = db_pool
        .begin()
        .await
        .map_err(internal("start impact transaction"))?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target =
        resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let version = current_version(&mut tx, &target, request.id).await?;
    Ok(TableUpdateImpactResponse {
        affected_profiles: affected_profiles_for_put(&mut tx, &target, request.id, version).await?,
    })
}

pub async fn archive_table_data(
    db_pool: &PgPool,
    request: ArchiveTableDataRequest,
    actor_id: Uuid,
) -> Result<ArchiveTableDataResponse, Status> {
    if request.expected_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }
    let mut tx = db_pool
        .begin()
        .await
        .map_err(internal("start archive transaction"))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx)
        .await
        .map_err(internal("isolate archive transaction"))?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target =
        resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    let source =
        crate::catalog::shared::table_source::load(&mut *tx, target.table_definition_id).await?;
    crate::catalog::shared::features::require(
        &mut *tx,
        target.table_definition_id,
        common::proto::komp_ac::table_definition::CatalogFeature::ArchiveRows,
    )
    .await?;
    let qualified_table = source.physical_relation();
    let scope = source.scope_predicate();
    let mut columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
        &mut *tx,
        target.table_definition_id,
        &[],
    )
    .await
    .map_err(row_error)?;
    let mut extra =
        crate::tables_data::source_extra_columns(&mut *tx, target.table_definition_id).await?;
    let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(&mut tx, target.table_definition_id).await?;
    columns.retain(|column| !virtual_columns.contains(&column.physical_name));
    extra.retain(|column| !virtual_columns.contains(column));
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut *tx, target.table_definition_id, &columns).await?;
    let typed_fields = crate::tables_data::source_string_select(&columns, &extra, "current_row", &sources)?;
    let mut json_fields = vec![
        "('id', to_jsonb(current_row.id))".to_owned(),
        "('deleted', to_jsonb(current_row.deleted))".to_owned(),
        "('row_revision', to_jsonb(current_row.row_revision))".to_owned(),
        "('version', to_jsonb(current_row.version))".to_owned(),
    ];
    for column in &columns {
        if common::system_column::is_internal_column(&column.physical_name)
            || column.field_type.is_temporal()
        {
            continue;
        }
        let numeric = column.field_type.is_decimal();
        json_fields.push(format!(
            "('{}', to_jsonb(current_row.{}{}))",
            column.physical_name.replace("'", "''"),
            quote(&column.physical_name),
            if numeric { "::TEXT" } else { "" }
        ));
    }
    for name in &extra {
        json_fields.push(format!(
            "('{}', to_jsonb(current_row.{}))",
            name.replace("'", "''"),
            quote(name)
        ));
    }
    let json_fields = json_fields.join(", ");
    let snapshot_sql = format!(
        "SELECT (SELECT jsonb_object_agg(value.name, value.data) FROM (VALUES {json_fields}) AS value(name, data)) AS snapshot, {typed_fields} FROM {qualified_table} current_row \
         WHERE id = $1 AND deleted = FALSE AND {scope} FOR UPDATE"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(snapshot_sql))
        .bind(request.id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(internal("load row for archiving"))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-43bf7c34cc60"))?;
    let revision = row
        .try_get::<String, _>("row_revision")
        .map_err(row_error)?
        .parse::<i64>()
        .map_err(crate::error::internal)?;
    if revision != request.expected_revision {
        return Err(super::row_stale_status(crate::i18n::text_args(
            "server-detail-1cd51e15d842",
            &[
                ("v0", format!("{}", request.id)),
                ("v1", format!("{}", request.expected_revision)),
                ("v2", format!("{}", revision)),
            ],
        )));
    }
    let version = row
        .try_get::<String, _>("version")
        .map_err(row_error)?
        .parse::<i64>()
        .map_err(crate::error::internal)?;
    let mut snapshot: Value = row.try_get("snapshot").map_err(row_error)?;
    let typed = crate::tables_data::source_row_strings(&row, &columns, &extra)?;
    let values = snapshot
        .as_object_mut()
        .ok_or_else(|| crate::error::internal("Archive snapshot is not a row"))?;
    for column in &columns {
        if column.field_type.is_temporal()
            || column.field_type.is_decimal()
        {
            let text = typed
                .get(&column.physical_name)
                .ok_or_else(|| crate::error::internal("Missing archived typed column"))?;
            values.insert(
                column.physical_name.clone(),
                if text.is_empty() {
                    Value::Null
                } else {
                    Value::String(text.clone())
                },
            );
        }
    }
    values.insert(
        "created_at".into(),
        Value::String(typed.get("created_at").cloned().unwrap_or_default()),
    );
    if let Some(storage) = &source.storage {
        let values = snapshot
            .as_object_mut()
            .ok_or_else(|| crate::error::internal("Archive snapshot is not a row"))?;
        values.retain(|physical, _| {
            matches!(
                physical.as_str(),
                "id" | "deleted" | "row_revision" | "version" | "created_at"
            ) || storage
                .columns
                .iter()
                .any(|column| column.physical_name == *physical)
                || storage
                    .links
                    .iter()
                    .any(|link| link.version_column == *physical)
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
    .ok_or_else(|| crate::i18n::status(tonic::Code::AlreadyExists, "server-6315c7c6fee2"))?;
    let archived_at: jiff_sqlx::Timestamp = archive.try_get("archived_at").map_err(row_error)?;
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
        archived_at: archived_at.to_jiff().to_string(),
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
    // Only COPIED links keep a saved version that this put supersedes.
    let links: Vec<_> = load_incoming_links(tx, target.table_definition_id)
        .await?
        .into_iter()
        .filter(|link| link.mode == common::proto::komp_ac::table_definition::LinkMode::Copied)
        .collect();
    if links.is_empty() {
        return Ok(Vec::new());
    }
    Ok(profiles_using_incoming_links(tx, links, row_id, version)
        .await?
        .into_iter()
        .collect())
}

pub async fn row_has_lookup_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
) -> Result<bool, Status> {
    let links: Vec<_> = load_incoming_links(tx, target.table_definition_id)
        .await?
        .into_iter()
        .filter(|link| link.mode == common::proto::komp_ac::table_definition::LinkMode::Lookup)
        .collect();
    if links.is_empty() {
        return Ok(false);
    }
    // LOOKUP references match any version, so the version is not used.
    Ok(!profiles_using_incoming_links(tx, links, row_id, 0)
        .await?
        .is_empty())
}

pub async fn row_version_has_references(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    row_id: i64,
    version: i64,
) -> Result<bool, Status> {
    Ok(!profiles_using_version(tx, target, row_id, version)
        .await?
        .is_empty())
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
    source_table_id: i64,
    source_is_global: bool,
    link_column: String,
    version_column: String,
    has_linked_values: bool,
    in_label: bool,
    mode: common::proto::komp_ac::table_definition::LinkMode,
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
    require_unfrozen(tx, table_definition_id, vec![(row_id, version)], &mut BTreeSet::new()).await
}

/// Refuses editing `rows` (id, version) in place while saved linked values show
/// them: through a COPIED link, or through a LOOKUP link (its linked values or
/// label) of a row that is itself shown that way. A COPIED link without linked
/// values only asks for confirmation (`affected_profiles_for_put`). `seen` ends cycles.
fn require_unfrozen<'a, 'c: 'a>(
    tx: &'a mut Transaction<'c, Postgres>,
    table_definition_id: i64,
    rows: Vec<(i64, i64)>,
    seen: &'a mut BTreeSet<(i64, i64, i64)>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Status>> + Send + 'a>> {
    Box::pin(async move {
        let rows = rows.into_iter()
            .filter(|(id, version)| seen.insert((table_definition_id, *id, *version)))
            .collect::<Vec<_>>();
        if rows.is_empty() {
            return Ok(());
        }
        let (ids, versions): (Vec<i64>, Vec<i64>) = rows.into_iter().unzip();
        let links = load_incoming_links(tx, table_definition_id).await?;
        for link in links {
            let copied = link.mode == common::proto::komp_ac::table_definition::LinkMode::Copied;
            if copied && !link.has_linked_values || !copied && !link.has_linked_values && !link.in_label {
                continue;
            }
            let referencing = format!(
                "FROM {} referencing_rows JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) target(id, version)
                   ON referencing_rows.{} = target.id AND referencing_rows.{} = target.version",
                link.read_source,
                quote(&link.link_column),
                quote(&link.version_column),
            );
            if copied {
                if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!("SELECT EXISTS (SELECT 1 {referencing})")))
                    .bind(&ids)
                    .bind(&versions)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(internal("check stored linked values"))?
                {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-a8f87ed39a56",
                    ));
                }
                continue;
            }
            let shown_in = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
                "SELECT DISTINCT referencing_rows.id, referencing_rows.version {referencing}"
            )))
            .bind(&ids)
            .bind(&versions)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal("check rows showing the row"))?;
            if !shown_in.is_empty() {
                require_unfrozen(tx, link.source_table_id, shown_in, seen).await?;
            }
        }
        Ok(())
    })
}

async fn load_incoming_links(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
) -> Result<Vec<IncomingLink>, Status> {
    let rows = sqlx::query(
        r#"SELECT source_schema.name AS schema_name, source.table_name, source.schema_id, binding.storage,
                  source.is_global, source.id AS source_id, source_column.physical_name, link.version_column_name, link.mode,
                  EXISTS (SELECT 1 FROM table_definition_link_projections projection
                          WHERE projection.link_column_id = link.column_id) AS has_linked_values,
                  source_column.display_name = ANY(source.row_display_columns) AS in_label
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
    let mut links = Vec::with_capacity(rows.len());
    for row in rows {
        let source = crate::catalog::shared::table_source::load(&mut **tx, row.get("source_id")).await?;
        links.push(IncomingLink {
            schema: row.try_get("schema_name").map_err(row_error)?,
            read_source: source.read_sql(),
            source_table_id: row.try_get("source_id").map_err(row_error)?,
            source_is_global: row.try_get("is_global").map_err(row_error)?,
            link_column: row.try_get("physical_name").map_err(row_error)?,
            version_column: row.try_get("version_column_name").map_err(row_error)?,
            has_linked_values: row.try_get("has_linked_values").map_err(row_error)?,
            in_label: row.try_get::<Option<bool>, _>("in_label").map_err(row_error)?.unwrap_or(false),
            mode: crate::table_definition::models::read_link_mode(&row)?,
        });
    }
    Ok(links)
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
        let version_condition = match link.mode {
            common::proto::komp_ac::table_definition::LinkMode::Lookup => String::new(),
            common::proto::komp_ac::table_definition::LinkMode::Copied => {
                format!(" AND {} = $2", quote(&link.version_column))
            }
        };
        let reference_exists = format!(
            "EXISTS (SELECT 1 FROM {} referencing_rows WHERE {} = $1{version_condition} AND deleted = FALSE)",
            link.read_source,
            quote(&link.link_column),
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
        "SELECT DISTINCT profile FROM ({}) incoming_references WHERE $2::BIGINT IS NOT NULL ORDER BY profile",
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
    let source =
        crate::catalog::shared::table_source::load(&mut **tx, target.table_definition_id).await?;
    let sql = format!(
        "SELECT version FROM {} current_source WHERE id = $1 AND deleted = FALSE FOR KEY SHARE",
        source.read_sql(),
    );
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal("load row version"))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-43bf7c34cc60"))
}

fn internal(context: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("Failed to {context}: {error}"))
}

fn row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid archive row: {error}"))
}
