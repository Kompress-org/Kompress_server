// src/tables_data/operations/get_table_data.rs

use crate::catalog::column_mapping::{load_table_column_mappings, ordered_display_names};
use crate::catalog::schema_qualifier::qualify_table_name_for_data;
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
    let mut loaded = load_table_data_payload_for_timezone(
        db_pool,
        profile_name.clone(),
        table_name,
        record_id,
        requested_version,
        user_timezone,
    )
    .await?;

    for link in loaded.links {
        let Some(id) = loaded
            .response
            .data
            .get(&link.display_name)
            .and_then(|value| value.trim().parse::<i64>().ok())
        else {
            continue;
        };
        let saved = load_table_data_payload_for_timezone(
            db_pool,
            profile_name.clone(),
            link.target_table.clone(),
            id,
            link.saved_version,
            user_timezone,
        )
        .await?;
        if readable_link_targets
            .is_some_and(|targets| !targets.contains(&link.target_table_id))
        {
            loaded.response.resolved_links.insert(
                link.display_name,
                ResolvedTableLink {
                    id,
                    saved: Some(restricted_link_version(link.saved_version, saved.response)),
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
            match load_table_data_payload_for_timezone(
                db_pool,
                profile_name.clone(),
                link.target_table,
                id,
                0,
                user_timezone,
            )
            .await
            {
                Ok(current) => {
                    let changed_fields =
                        changed_link_fields(&saved.response.data, &current.response.data);
                    (
                        ResolvedTableLinkStatus::Superseded,
                        Some(ResolvedTableLinkUpdate {
                            version: current.response.row_version,
                            data: current.response.data,
                            row_display_values: current.response.row_display_values,
                            changed_fields,
                        }),
                    )
                }
                Err(status) if status.code() == tonic::Code::NotFound => {
                    (ResolvedTableLinkStatus::Unavailable, None)
                }
                Err(status) => return Err(status),
            }
        };

        loaded.response.resolved_links.insert(
            link.display_name,
            ResolvedTableLink {
                id,
                saved: Some(ResolvedTableLinkVersion {
                    version: link.saved_version,
                    data: saved.response.data,
                    row_display_values: saved.response.row_display_values,
                    row_display_columns: saved.response.row_display_columns,
                }),
                status: status as i32,
                newer,
            },
        );
    }

    Ok(loaded.response)
}

#[derive(Debug)]
struct StoredLink {
    display_name: String,
    target_table_id: i64,
    target_table: String,
    saved_version: i64,
}

struct LoadedRowPayload {
    response: GetTableDataResponse,
    current_version: i64,
    current_deleted: bool,
    links: Vec<StoredLink>,
}

async fn load_table_data_payload_for_timezone(
    db_pool: &PgPool,
    profile_name: String,
    table_name: String,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
) -> Result<LoadedRowPayload, Status> {

    crate::catalog::table_resolution::require_profile(db_pool, &profile_name).await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;

    // Lookup table_definition
    let table_def = sqlx::query(
        r#"SELECT id, columns, row_display_columns FROM table_definitions
        WHERE id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?;

    let table_def = table_def.ok_or_else(|| Status::not_found("Table not found"))?;
    let table_def_id: i64 = table_def
        .try_get("id")
        .map_err(|e| crate::error::internal(format!("Table id read error: {}", e)))?;
    let stored_columns_json: serde_json::Value = table_def
        .try_get("columns")
        .map_err(|e| crate::error::internal(format!("Column metadata read error: {}", e)))?;
    let mut row_display_columns: Vec<String> = table_def
        .try_get("row_display_columns")
        .map_err(|e| crate::error::internal(format!("Row display columns read error: {}", e)))?;
    // Parse user-defined columns from JSON
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(stored_columns_json)
        .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_def_id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;

    let user_columns = ordered_display_names(&column_mappings);
    let temporal_types = column_mappings
        .iter()
        .filter_map(|mapping| {
            TemporalType::parse(&mapping.field_type)
                .ok()
                .map(|temporal_type| (mapping.display_name.clone(), temporal_type))
        })
        .collect::<HashMap<_, _>>();

    // Links are ordinary columns and already listed among the user columns by
    // their alias; only the built-in account reference is a system column.
    let mut foreign_key_columns: Vec<String> = Vec::new();
    let has_account_reference = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_accounting_definitions
               WHERE table_definition_id = $1
           )"#,
    )
    .bind(table_def_id)
    .fetch_one(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Accounting reference lookup error: {e}")))?;
    if has_account_reference {
        foreign_key_columns.push(ACCOUNT_REFERENCE_COLUMN.to_string());
    }

    // The system columns that precede the user columns. `created_at` follows
    // them in the table but is not part of a data response.
    let mut all_column_names = LEADING_SYSTEM_COLUMNS
        .iter()
        .map(|column| column.name.to_string())
        .collect::<Vec<_>>();
    all_column_names.extend(user_columns.clone());
    all_column_names.extend(foreign_key_columns);

    if requested_version < 0 {
        return Err(Status::not_found("Record not found"));
    }
    let qualified_table = qualify_table_name_for_data(db_pool, &profile_name, &table_name).await?;
    let version_sql = format!(
        "SELECT version, deleted FROM {} WHERE id = $1",
        qualified_table,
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
    let mut select_columns = all_column_names
        .iter()
        .map(|name| {
            if let Some(mapping) = column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *name)
            {
                if temporal_types.contains_key(&mapping.display_name)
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
    let link_version_rows = sqlx::query(
        r#"SELECT source_column.display_name, link.version_column_name,
                  target.id AS target_table_id, target.table_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1
           ORDER BY source_column.ordinal"#,
    )
    .bind(table_def_id)
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Link version lookup error: {e}")))?;
    let mut link_version_aliases = Vec::with_capacity(link_version_rows.len());
    for (index, link) in link_version_rows.into_iter().enumerate() {
        let display_name: String = link.try_get("display_name")
            .map_err(|e| crate::error::internal(format!("Link name read error: {e}")))?;
        let version_column: String = link.try_get("version_column_name")
            .map_err(|e| crate::error::internal(format!("Link version column read error: {e}")))?;
        let target_table: String = link.try_get("table_name")
            .map_err(|e| crate::error::internal(format!("Link target read error: {e}")))?;
        let target_table_id: i64 = link.try_get("target_table_id")
            .map_err(|e| crate::error::internal(format!("Link target id read error: {e}")))?;
        let alias = format!("__link_version_{index}");
        select_columns.push(format!(
            "{qualifier}\"{}\" AS \"{}\"",
            version_column.replace('"', "\"\""), alias,
        ));
        link_version_aliases.push((display_name, target_table_id, target_table, alias));
    }
    let columns_clause = select_columns.join(", ");

    let sql = if archived {
        format!(
            "SELECT {} FROM table_row_archives archive_row \
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{}, archive_row.snapshot) restored \
             WHERE archive_row.source_row_id = $1 AND archive_row.table_definition_id = $2 \
               AND archive_row.version_number = $3",
            columns_clause, qualified_table,
        )
    } else {
        format!(
            "SELECT {} FROM {} WHERE id = $1 AND deleted = false",
            columns_clause, qualified_table,
        )
    };

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    if archived {
        query = query.bind(record_id).bind(table_def_id).bind(selected_version);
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
                        table_name, qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!("Database error: {}", e)));
        }
    };

    let mut data = HashMap::new();
    for column_name in &all_column_names {
        let mapping = column_mappings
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
        } else if let Some(temporal_type) = temporal_types.get(column_name) {
            let mapping = column_mappings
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
    expose_account_output(db_pool, &profile_name, &mut data).await?;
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
    for (display_name, target_table_id, target_table, alias) in link_version_aliases {
        if let Some(version) = row.try_get::<Option<i64>, _>(alias.as_str())
            .map_err(|e| crate::error::internal(format!("Link version read error: {e}")))?
        {
            links.push(StoredLink {
                display_name,
                target_table_id,
                target_table,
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
        current_version,
        current_deleted,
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
