// src/tables_data/operations/get_table_data.rs

use crate::catalog::column_mapping::{load_table_column_mappings, ordered_display_names};
use crate::catalog::schema_qualifier::qualified_table_name;
use crate::catalog::table_resolution::ResolvedTable;
use crate::catalog::column_mapping::TableColumnMapping;
use crate::column_types::temporal::{
    TemporalKind, TemporalType, format_interval_for_kind, format_timestamp_for_user,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{
    GetTableDataVersionRequest, GetTableDataRequest, GetTableDataResponse, ResolvedTableLink,
    ResolvedTableLinkStatus, ResolvedTableLinkUpdate, ResolvedTableLinkVersion,
};
use common::system_column::{
    ACCOUNT_API_COLUMN, ACCOUNT_REFERENCE_COLUMN, LEADING_SYSTEM_COLUMNS,
};
use jiff_sqlx::{
    Date as SqlxDate, DateTime as SqlxDateTime, Span as SqlxSpan, Time as SqlxTime,
    Timestamp as SqlxTimestamp,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use std::collections::{BTreeSet, HashMap, HashSet};
use tonic::Status;

use crate::column_types::money::money_from_decimal;
use super::expose_account_output;

pub async fn get_table_data(
    db_pool: &PgPool,
    request: GetTableDataRequest,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_table_data_for_timezone(
    db_pool: &PgPool,
    request: GetTableDataRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_for_timezone_with_link_access(db_pool, request, user_timezone, None).await
}

pub async fn get_table_data_for_timezone_with_link_access(
    db_pool: &PgPool,
    request: GetTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    load_table_data_version_for_timezone(
        db_pool,
        request.profile_name,
        request.table_name,
        request.id,
        0,
        user_timezone,
        readable_link_targets,
    ).await
}

pub async fn get_table_data_version_for_timezone(
    db_pool: &PgPool,
    request: GetTableDataVersionRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_version_for_timezone_with_link_access(db_pool, request, user_timezone, None).await
}

pub async fn get_table_data_version_for_timezone_with_link_access(
    db_pool: &PgPool,
    request: GetTableDataVersionRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    load_table_data_version_for_timezone(
        db_pool,
        request.profile_name,
        request.table_name,
        request.id,
        request.version,
        user_timezone,
        readable_link_targets,
    ).await
}

async fn load_table_data_version_for_timezone(
    db_pool: &PgPool,
    profile_name: String,
    table_name: String,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    crate::catalog::table_resolution::require_profile(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    ).await?;
    load_table_data_version_with_resolved(
        db_pool,
        profile_name,
        resolved,
        record_id,
        requested_version,
        user_timezone,
        readable_link_targets,
    ).await
}

pub(super) async fn load_table_data_version_with_resolved(
    db_pool: &PgPool,
    profile_name: String,
    resolved: ResolvedTable,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let source_plan = load_table_read_plan(db_pool, resolved).await?;
    let mut plans = HashMap::from([(source_plan.resolved.table_definition_id, source_plan.clone())]);
    let mut loaded = load_table_data_payload_with_plan(
        db_pool,
        &profile_name,
        &source_plan,
        record_id,
        requested_version,
        user_timezone,
    ).await?;

    let mut pending_by_target =
        HashMap::<i64, (ResolvedTable, Vec<(StoredLink, i64)>)>::new();
    for link in loaded.links {
        let Some(id) = loaded
            .response
            .data
            .get(&link.display_name)
            .and_then(|value| value.trim().parse::<i64>().ok())
        else {
            continue;
        };
        pending_by_target
            .entry(link.target.table_definition_id)
            .or_insert_with(|| (link.target.clone(), Vec::new()))
            .1
            .push((link, id));
    }

    for (target_table_id, (target, pending_links)) in pending_by_target {
        let target_plan = match plans.get(&target_table_id) {
            Some(plan) => plan.clone(),
            None => {
                let plan = load_table_read_plan(db_pool, target).await?;
                plans.insert(target_table_id, plan.clone());
                plan
            }
        };
        let requested_rows = pending_links
            .iter()
            .map(|(link, id)| (*id, link.saved_version))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let target_readable = readable_link_targets
            .is_none_or(|targets| targets.contains(&target_table_id));
        let batched_rows = load_link_rows_batch(
            db_pool,
            &profile_name,
            &target_plan,
            &requested_rows,
            user_timezone,
            target_readable,
        ).await?;

        for (link, id) in pending_links {
            let saved = batched_rows
                .get(&(id, link.saved_version))
                .ok_or_else(|| Status::not_found("Linked record version not found"))?;
            if !target_readable {
                loaded.response.resolved_links.insert(
                    link.display_name,
                    ResolvedTableLink {
                        id,
                        saved: Some(restricted_link_version(
                            link.saved_version,
                            saved.saved.clone(),
                        )),
                        status: ResolvedTableLinkStatus::Restricted as i32,
                        newer: None,
                    },
                );
                continue;
            }
            let (status, newer) = if saved.current_deleted {
                (ResolvedTableLinkStatus::Deleted, None)
            } else if saved.current_version == link.saved_version {
                (ResolvedTableLinkStatus::Current, None)
            } else {
                let current = saved.current.as_ref().ok_or_else(|| {
                    crate::error::internal("Current linked row data was not loaded")
                })?;
                let changed_fields = changed_link_fields(&saved.saved.data, &current.data);
                (
                    ResolvedTableLinkStatus::Superseded,
                    Some(ResolvedTableLinkUpdate {
                        version: saved.current_version,
                        data: current.data.clone(),
                        row_display_values: current.row_display_values.clone(),
                        changed_fields,
                    }),
                )
            };
            loaded.response.resolved_links.insert(
                link.display_name,
                ResolvedTableLink {
                    id,
                    saved: Some(ResolvedTableLinkVersion {
                        version: link.saved_version,
                        data: saved.saved.data.clone(),
                        row_display_values: saved.saved.row_display_values.clone(),
                        row_display_columns: saved.saved.row_display_columns.clone(),
                    }),
                    status: status as i32,
                    newer,
                },
            );
        }
    }

    Ok(loaded.response)
}

#[derive(Clone, Debug)]
struct StoredLink {
    display_name: String,
    target: ResolvedTable,
    saved_version: i64,
}

#[derive(Clone)]
struct LinkColumnPlan {
    display_name: String,
    target: ResolvedTable,
    version_column: String,
    alias: String,
}

#[derive(Clone)]
struct TableReadPlan {
    resolved: ResolvedTable,
    qualified_table: String,
    column_mappings: Vec<TableColumnMapping>,
    temporal_types: HashMap<String, TemporalType>,
    all_column_names: Vec<String>,
    row_display_columns: Vec<String>,
    link_columns: Vec<LinkColumnPlan>,
}

struct LoadedRowPayload {
    response: GetTableDataResponse,
    links: Vec<StoredLink>,
}

async fn load_table_read_plan(
    db_pool: &PgPool,
    resolved: ResolvedTable,
) -> Result<TableReadPlan, Status> {
    let definition = sqlx::query(
        r#"SELECT columns, row_display_columns FROM table_definitions WHERE id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Table lookup error: {error}")))?
    .ok_or_else(|| Status::not_found("Table not found"))?;
    let stored_columns_json: serde_json::Value = definition
        .try_get("columns")
        .map_err(plan_row_error)?;
    let row_display_columns = definition
        .try_get("row_display_columns")
        .map_err(plan_row_error)?;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(stored_columns_json)
        .map_err(|error| crate::error::internal(format!("Column parsing error: {error}")))?;
    let column_mappings = load_table_column_mappings(
        db_pool,
        resolved.table_definition_id,
        &stored_columns,
    )
    .await
    .map_err(|error| crate::error::internal(format!("Column mapping lookup error: {error}")))?;
    let temporal_types = column_mappings
        .iter()
        .filter_map(|mapping| {
            TemporalType::parse(&mapping.field_type)
                .ok()
                .map(|temporal_type| (mapping.display_name.clone(), temporal_type))
        })
        .collect::<HashMap<_, _>>();
    let has_account_reference = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_accounting_definitions
               WHERE table_definition_id = $1
           )"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_one(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Accounting reference lookup error: {error}")))?;
    let mut all_column_names = LEADING_SYSTEM_COLUMNS
        .iter()
        .map(|column| column.name.to_string())
        .collect::<Vec<_>>();
    all_column_names.extend(ordered_display_names(&column_mappings));
    if has_account_reference {
        all_column_names.push(ACCOUNT_REFERENCE_COLUMN.to_string());
    }

    let link_rows = sqlx::query(
        r#"SELECT source_column.display_name, link.version_column_name,
                  target.id AS target_table_id, target.table_name AS target_table_name,
                  target.is_global AS target_is_global,
                  target_schema.id AS target_schema_id,
                  target_schema.name AS target_schema_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1
           ORDER BY source_column.ordinal"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Link version lookup error: {error}")))?;
    let link_columns = link_rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            Ok(LinkColumnPlan {
                display_name: row.try_get("display_name").map_err(plan_row_error)?,
                target: ResolvedTable {
                    schema_id: row.try_get("target_schema_id").map_err(plan_row_error)?,
                    schema_name: row.try_get("target_schema_name").map_err(plan_row_error)?,
                    table_definition_id: row.try_get("target_table_id").map_err(plan_row_error)?,
                    table_name: row.try_get("target_table_name").map_err(plan_row_error)?,
                    is_global: row.try_get("target_is_global").map_err(plan_row_error)?,
                },
                version_column: row.try_get("version_column_name").map_err(plan_row_error)?,
                alias: format!("__link_version_{index}"),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let qualified_table = qualified_table_name(&resolved.schema_name, &resolved.table_name);

    Ok(TableReadPlan {
        resolved,
        qualified_table,
        column_mappings,
        temporal_types,
        all_column_names,
        row_display_columns,
        link_columns,
    })
}

fn plan_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid table read metadata: {error}"))
}

#[derive(Clone)]
struct BatchedLinkRow {
    saved: GetTableDataResponse,
    current: Option<GetTableDataResponse>,
    current_version: i64,
    current_deleted: bool,
}

async fn load_link_rows_batch(
    db_pool: &PgPool,
    profile_name: &str,
    plan: &TableReadPlan,
    requested_rows: &[(i64, i64)],
    user_timezone: &str,
    include_full_data: bool,
) -> Result<HashMap<(i64, i64), BatchedLinkRow>, Status> {
    if requested_rows.is_empty() {
        return Ok(HashMap::new());
    }
    let ids = requested_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let versions = requested_rows
        .iter()
        .map(|(_, version)| *version)
        .collect::<Vec<_>>();
    let mut selected_columns = vec![
        "requested.id AS __requested_id".to_string(),
        "requested.saved_version AS __saved_version".to_string(),
        "current_row.version AS __current_version".to_string(),
        "current_row.deleted AS __current_deleted".to_string(),
    ];
    let selected_public_columns = if include_full_data {
        plan.all_column_names.clone()
    } else {
        plan.row_display_columns.clone()
    };
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let physical_name = mapping
            .map(|mapping| mapping.physical_name.as_str())
            .unwrap_or(column_name);
        let physical_name = physical_name.replace('"', "\"\"");
        let saved_value = format!(
            "CASE WHEN requested.saved_version = current_row.version \
             THEN current_row.\"{physical_name}\" ELSE archived_row.\"{physical_name}\" END"
        );
        let current_value = format!("current_row.\"{physical_name}\"");
        let native_value = mapping.is_some_and(|mapping| {
            plan.temporal_types.contains_key(&mapping.display_name)
                || mapping.field_type.eq_ignore_ascii_case("money")
        });
        if native_value {
            selected_columns.push(format!("{saved_value} AS \"__saved_{index}\""));
            if include_full_data {
                selected_columns.push(format!("{current_value} AS \"__current_{index}\""));
            }
        } else {
            selected_columns.push(format!(
                "COALESCE(({saved_value})::TEXT, '') AS \"__saved_{index}\""
            ));
            if include_full_data {
                selected_columns.push(format!(
                    "COALESCE(({current_value})::TEXT, '') AS \"__current_{index}\""
                ));
            }
        }
    }
    let sql = format!(
        "WITH requested AS (\
             SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version)\
         ) \
         SELECT {} \
         FROM requested \
         JOIN {} current_row ON current_row.id = requested.id \
         LEFT JOIN table_row_archives archive_row \
           ON archive_row.table_definition_id = {} \
          AND archive_row.source_row_id = requested.id \
          AND archive_row.version_number = requested.saved_version \
         LEFT JOIN LATERAL jsonb_populate_record(NULL::{}, archive_row.snapshot) archived_row \
           ON archive_row.id IS NOT NULL \
         WHERE requested.saved_version = current_row.version OR archive_row.id IS NOT NULL",
        selected_columns.join(", "),
        plan.qualified_table,
        plan.resolved.table_definition_id,
        plan.qualified_table,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .bind(versions)
        .fetch_all(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Batch linked-row lookup failed: {error}")))?;
    let mut loaded = HashMap::new();
    for row in rows {
        let id: i64 = row.try_get("__requested_id").map_err(plan_row_error)?;
        let saved_version: i64 = row.try_get("__saved_version").map_err(plan_row_error)?;
        let current_version: i64 = row.try_get("__current_version").map_err(plan_row_error)?;
        let current_deleted: bool = row.try_get("__current_deleted").map_err(plan_row_error)?;
        if current_deleted && saved_version == current_version {
            continue;
        }
        let mut saved_data = decode_batched_row(
            &row,
            plan,
            &selected_public_columns,
            "__saved_",
            user_timezone,
        )?;
        expose_account_output(db_pool, profile_name, &mut saved_data).await?;
        let row_display_columns = public_row_display_columns(plan);
        let saved_display_values = display_values(&saved_data, &row_display_columns);
        let saved = GetTableDataResponse {
            data: saved_data,
            row_display_values: saved_display_values,
            row_display_columns: row_display_columns.clone(),
            resolved_links: HashMap::new(),
            row_version: saved_version,
        };
        let current = if !include_full_data || current_deleted || current_version == saved_version {
            None
        } else {
            let mut current_data = decode_batched_row(
                &row,
                plan,
                &selected_public_columns,
                "__current_",
                user_timezone,
            )?;
            expose_account_output(db_pool, profile_name, &mut current_data).await?;
            Some(GetTableDataResponse {
                row_display_values: display_values(&current_data, &row_display_columns),
                data: current_data,
                row_display_columns,
                resolved_links: HashMap::new(),
                row_version: current_version,
            })
        };
        loaded.insert(
            (id, saved_version),
            BatchedLinkRow { saved, current, current_version, current_deleted },
        );
    }
    Ok(loaded)
}

fn decode_batched_row(
    row: &sqlx::postgres::PgRow,
    plan: &TableReadPlan,
    selected_public_columns: &[String],
    alias_prefix: &str,
    user_timezone: &str,
) -> Result<HashMap<String, String>, Status> {
    let mut data = HashMap::new();
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let alias = format!("{alias_prefix}{index}");
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let value = decode_column_value(
            row,
            &alias,
            column_name,
            mapping,
            plan.temporal_types.get(column_name),
            user_timezone,
        )?;
        data.insert(column_name.clone(), value);
    }
    Ok(data)
}

fn public_row_display_columns(plan: &TableReadPlan) -> Vec<String> {
    plan.row_display_columns
        .iter()
        .map(|column| {
            if column == ACCOUNT_REFERENCE_COLUMN {
                ACCOUNT_API_COLUMN.to_string()
            } else {
                column.clone()
            }
        })
        .collect()
}

fn display_values(data: &HashMap<String, String>, columns: &[String]) -> Vec<String> {
    columns
        .iter()
        .map(|column| data.get(column).cloned().unwrap_or_default())
        .collect()
}

fn decode_column_value(
    row: &sqlx::postgres::PgRow,
    sql_alias: &str,
    public_name: &str,
    mapping: Option<&TableColumnMapping>,
    temporal_type: Option<&TemporalType>,
    user_timezone: &str,
) -> Result<String, Status> {
    if mapping.is_some_and(|mapping| mapping.field_type.eq_ignore_ascii_case("money")) {
        let currency = mapping
            .and_then(|mapping| mapping.currency.as_deref())
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "MONEY column '{}' is missing its currency",
                    public_name
                ))
            })?;
        return row
            .try_get::<Option<Decimal>, _>(sql_alias)
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to get money column {}: {}",
                    public_name, error
                ))
            })?
            .map(|amount| {
                money_from_decimal(amount, currency)
                    .map(|money| money.amount().to_string())
                    .map_err(crate::error::internal)
            })
            .transpose()
            .map(|value| value.unwrap_or_default());
    }
    let Some(temporal_type) = temporal_type else {
        return row.try_get::<String, _>(sql_alias).map_err(|error| {
            crate::error::internal(format!(
                "Failed to get column {}: {}",
                public_name, error
            ))
        });
    };
    let decode_error = |error| {
        crate::error::internal(format!("Failed to get column {}: {}", public_name, error))
    };
    match temporal_type.kind() {
        TemporalKind::Instant | TemporalKind::UserDateTime => {
            let stored = row
                .try_get::<Option<SqlxTimestamp>, _>(sql_alias)
                .map_err(decode_error)?;
            match stored {
                Some(value) => format_timestamp_for_user(value.to_jiff(), user_timezone),
                None => Ok(String::new()),
            }
        }
        TemporalKind::RawDateTime => row
            .try_get::<Option<SqlxDateTime>, _>(sql_alias)
            .map_err(decode_error)
            .map(|value| value.map(|value| value.to_jiff().to_string()).unwrap_or_default()),
        TemporalKind::Date => row
            .try_get::<Option<SqlxDate>, _>(sql_alias)
            .map_err(decode_error)
            .map(|value| value.map(|value| value.to_jiff().to_string()).unwrap_or_default()),
        TemporalKind::Time => row
            .try_get::<Option<SqlxTime>, _>(sql_alias)
            .map_err(decode_error)
            .map(|value| value.map(|value| value.to_jiff().to_string()).unwrap_or_default()),
        TemporalKind::Duration | TemporalKind::Period => {
            let stored = row
                .try_get::<Option<SqlxSpan>, _>(sql_alias)
                .map_err(decode_error)?;
            match stored {
                Some(value) => format_interval_for_kind(value, temporal_type.kind()),
                None => Ok(String::new()),
            }
        }
    }
}

async fn load_table_data_payload_with_plan(
    db_pool: &PgPool,
    profile_name: &str,
    plan: &TableReadPlan,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
) -> Result<LoadedRowPayload, Status> {
    if requested_version < 0 {
        return Err(Status::not_found("Record not found"));
    }
    let version_sql = format!(
        "SELECT version, deleted FROM {} WHERE id = $1",
        plan.qualified_table,
    );
    let current_row = sqlx::query(sqlx::AssertSqlSafe(version_sql))
        .bind(record_id)
        .fetch_optional(db_pool)
        .await
        .map_err(|e| crate::error::internal(format!("Version lookup error: {e}")))?
        .ok_or_else(|| Status::not_found("Record not found"))?;
    let current_version: i64 = current_row
        .try_get("version")
        .map_err(|e| crate::error::internal(format!("Version read error: {e}")))?;
    let current_deleted: bool = current_row
        .try_get("deleted")
        .map_err(|e| crate::error::internal(format!("Deleted state read error: {e}")))?;
    let selected_version = if requested_version == 0 { current_version } else { requested_version };
    let archived = selected_version != current_version;
    if current_deleted && !archived {
        return Err(Status::not_found("Record not found"));
    }
    let qualifier = if archived { "restored." } else { "" };
    let mut select_columns = plan.all_column_names
        .iter()
        .map(|name| {
            if let Some(mapping) = plan.column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *name)
            {
                if plan.temporal_types.contains_key(&mapping.display_name)
                    || mapping.field_type.eq_ignore_ascii_case("money")
                {
                    format!(
                        "{}\"{}\" AS \"{}\"",
                        qualifier, mapping.physical_name, mapping.display_name
                    )
                } else {
                    format!(
                        "COALESCE({}\"{}\"::TEXT, '') AS \"{}\"",
                        qualifier, mapping.physical_name, mapping.display_name
                    )
                }
            } else {
                format!("COALESCE({qualifier}\"{0}\"::TEXT, '') AS \"{0}\"", name)
            }
        })
        .collect::<Vec<_>>();
    for link in &plan.link_columns {
        select_columns.push(format!(
            "{qualifier}\"{}\" AS \"{}\"",
            link.version_column.replace('"', "\"\""), link.alias,
        ));
    }
    let columns_clause = select_columns.join(", ");

    let sql = if archived {
        format!(
            "SELECT {} FROM table_row_archives archive_row \
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{}, archive_row.snapshot) restored \
             WHERE archive_row.source_row_id = $1 AND archive_row.table_definition_id = $2 \
               AND archive_row.version_number = $3",
            columns_clause, plan.qualified_table,
        )
    } else {
        format!(
            "SELECT {} FROM {} WHERE id = $1 AND deleted = false",
            columns_clause, plan.qualified_table,
        )
    };

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    if archived {
        query = query.bind(record_id).bind(plan.resolved.table_definition_id).bind(selected_version);
    } else {
        query = query.bind(record_id);
    }
    let row_result = query.fetch_one(db_pool).await;

    let row = match row_result {
        Ok(row) => row,
        Err(sqlx::Error::RowNotFound) => return Err(Status::not_found("Record not found")),
        Err(e) => {
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        plan.resolved.table_name, plan.qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!("Database error: {}", e)));
        }
    };

    let mut data = HashMap::new();
    for column_name in &plan.all_column_names {
        let mapping = plan.column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let value = if mapping
            .is_some_and(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
        {
            let currency = mapping
                .and_then(|mapping| mapping.currency.as_deref())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        column_name
                    ))
                })?;
            row.try_get::<Option<Decimal>, _>(column_name.as_str())
                .map_err(|e| {
                    crate::error::internal(format!("Failed to get money column {}: {}", column_name, e))
                })?
                .map(|amount| {
                    money_from_decimal(amount, currency)
                        .map(|money| money.amount().to_string())
                        .map_err(crate::error::internal)
                })
                .transpose()?
                .unwrap_or_default()
        } else if let Some(temporal_type) = plan.temporal_types.get(column_name) {
            let mapping = plan.column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *column_name)
                .ok_or_else(|| crate::error::internal(format!("Missing mapping for {}", column_name)))?;
            let kind = temporal_type.kind();
            match kind {
                TemporalKind::Instant | TemporalKind::UserDateTime => {
                    let stored = row
                        .try_get::<Option<SqlxTimestamp>, _>(mapping.display_name.as_str())
                        .map_err(|e| {
                            crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                        })?;
                    match stored {
                        Some(value) => format_timestamp_for_user(value.to_jiff(), user_timezone)?,
                        None => String::new(),
                    }
                }
                TemporalKind::RawDateTime => row
                    .try_get::<Option<SqlxDateTime>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Date => row
                    .try_get::<Option<SqlxDate>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Time => row
                    .try_get::<Option<SqlxTime>, _>(mapping.display_name.as_str())
                    .map_err(|e| {
                        crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                    })?
                    .map(|value| value.to_jiff().to_string())
                    .unwrap_or_default(),
                TemporalKind::Duration | TemporalKind::Period => {
                    let stored = row
                        .try_get::<Option<SqlxSpan>, _>(mapping.display_name.as_str())
                        .map_err(|e| {
                            crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                        })?;
                    match stored {
                        Some(value) => format_interval_for_kind(value, kind)?,
                        None => String::new(),
                    }
                }
            }
        } else {
            row.try_get::<String, _>(column_name.as_str())
                .map_err(|e| {
                    crate::error::internal(format!("Failed to get column {}: {}", column_name, e))
                })?
        };
        data.insert(column_name.clone(), value);
    }
    expose_account_output(db_pool, profile_name, &mut data).await?;
    let mut row_display_columns = plan.row_display_columns.clone();
    for column in &mut row_display_columns {
        if column == ACCOUNT_REFERENCE_COLUMN {
            *column = ACCOUNT_API_COLUMN.to_string();
        }
    }

    // One value per display column, positionally aligned with them, so a column
    // that is NULL for this row stays visible as an empty slot.
    let row_display_values = row_display_columns
        .iter()
        .map(|column| data.get(column).cloned().unwrap_or_default())
        .collect();
    let mut links = Vec::new();
    for link in &plan.link_columns {
        if let Some(version) = row.try_get::<Option<i64>, _>(link.alias.as_str())
            .map_err(|e| crate::error::internal(format!("Link version read error: {e}")))?
        {
            links.push(StoredLink {
                display_name: link.display_name.clone(),
                target: link.target.clone(),
                saved_version: version,
            });
        }
    }

    Ok(LoadedRowPayload {
        response: GetTableDataResponse {
            data,
            row_display_values,
            row_display_columns,
            resolved_links: HashMap::new(),
            row_version: selected_version,
        },
        links,
    })
}

fn restricted_link_version(
    version: i64,
    response: GetTableDataResponse,
) -> ResolvedTableLinkVersion {
    let row_display_columns = response.row_display_columns;
    let display_columns = row_display_columns.iter().cloned().collect::<HashSet<_>>();
    let data = response
        .data
        .into_iter()
        .filter(|(column, _)| display_columns.contains(column))
        .collect();
    ResolvedTableLinkVersion {
        version,
        data,
        row_display_values: response.row_display_values,
        row_display_columns,
    }
}

fn changed_link_fields(
    saved: &HashMap<String, String>,
    current: &HashMap<String, String>,
) -> Vec<String> {
    saved
        .keys()
        .chain(current.keys())
        .filter(|column| !matches!(column.as_str(), "id" | "deleted" | "row_revision"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|column| saved.get(*column) != current.get(*column))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::restricted_link_version;
    use common::proto::komp_ac::tables_data::GetTableDataResponse;
    use std::collections::HashMap;

    #[test]
    fn restricted_link_contains_only_configured_display_columns() {
        let response = GetTableDataResponse {
            data: HashMap::from([
                ("id".to_string(), "7".to_string()),
                ("name".to_string(), "ACME".to_string()),
                ("ico".to_string(), "12345678".to_string()),
                ("iban".to_string(), "SK00 SECRET".to_string()),
                ("phone".to_string(), "+421900000000".to_string()),
            ]),
            row_display_values: vec!["ACME".to_string(), "12345678".to_string()],
            row_display_columns: vec!["name".to_string(), "ico".to_string()],
            resolved_links: HashMap::new(),
            row_version: 3,
        };

        let restricted = restricted_link_version(2, response);

        assert_eq!(restricted.version, 2);
        assert_eq!(restricted.row_display_columns, ["name", "ico"]);
        assert_eq!(restricted.row_display_values, ["ACME", "12345678"]);
        assert_eq!(restricted.data.len(), 2);
        assert_eq!(restricted.data["name"], "ACME");
        assert_eq!(restricted.data["ico"], "12345678");
        assert!(!restricted.data.contains_key("iban"));
        assert!(!restricted.data.contains_key("phone"));
        assert!(!restricted.data.contains_key("id"));
    }
}
