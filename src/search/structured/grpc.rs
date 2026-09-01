// src/search/structured/grpc.rs
use crate::catalog::column_mapping::{
    TableColumnMapping, display_to_physical_map, load_internal_column_names,
    load_table_column_mappings, physical_to_display_map,
    remap_row_json_to_display_names,
};
use common::system_column::{is_internal_column, is_system_column};
use common::alias::canonical_alias;
use crate::catalog::schema_qualifier::qualify_table_name_for_data;
use crate::column_types::temporal::{TemporalType, read_temporal_text};
use crate::table_definition::models::map_field_type;
use common::proto::komp_ac::search2::{
    ColumnFilter, FilterType, Search2Request, Search2Response, search2_response::Hit,
    search2_server::Search2,
};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use crate::auth::rbac;
use sqlx::PgPool;
use sqlx::Row;
use tonic::{Request, Response, Status};

pub struct Search2Service {
    pub db_pool: PgPool,
}

#[tonic::async_trait]
impl Search2 for Search2Service {
    async fn search_table(
        &self,
        request: Request<Search2Request>,
    ) -> Result<Response<Search2Response>, Status> {
        if common::alias::canonical_table_name(&request.get_ref().table_name) == "ledger_accounts" {
            rbac::authorize_account_catalog_search(
                &self.db_pool,
                &request,
                &request.get_ref().profile_name,
            )
            .await?;
        } else {
            rbac::authorize_table(
                &self.db_pool,
                &request,
                &request.get_ref().profile_name,
                &request.get_ref().table_name,
                rbac::action::READ,
            )
            .await?;
        }
        let req = request.into_inner();

        let (sql, bind_values, count_sql, column_mappings, row_display_columns) =
            build_search_query(&self.db_pool, &req)
                .await
                .map_err(|e| Status::invalid_argument(format!("Query build error: {}", e)))?;

        let rows = execute_query(
            &self.db_pool,
            &req.profile_name,
            &req.table_name,
            &sql,
            &bind_values,
            &column_mappings,
            &row_display_columns,
        )
        .await
        .map_err(|e| crate::error::internal(format!("Database error: {}", e)))?;

        let total_count = execute_count_query(&self.db_pool, &count_sql, &bind_values)
            .await
            .map_err(|e| crate::error::internal(format!("Count query error: {}", e)))?;

        let hits = rows
            .into_iter()
            .map(|row| Hit {
                id: row.id,
                content_json: row.content_json,
                match_info: Some(format!("SQL search on table: {}", req.table_name)),
                row_display_values: row.row_display_values,
                row_display_columns: row.row_display_columns,
            })
            .collect();

        Ok(Response::new(Search2Response { hits, total_count }))
    }
}

#[derive(Debug)]
struct QueryRow {
    id: i64,
    content_json: String,
    row_display_values: Vec<String>,
    row_display_columns: Vec<String>,
}

async fn build_search_query(
    db_pool: &PgPool,
    request: &Search2Request,
) -> Result<
    (
        String,
        Vec<String>,
        String,
        Vec<TableColumnMapping>,
        Vec<String>,
    ),
    String,
> {
    let profile_name = request.profile_name.trim();
    if profile_name.is_empty() {
        return Err("profile_name is required".to_string());
    }

    let qualified_table = qualify_table_name_for_data(db_pool, profile_name, &request.table_name)
        .await
        .map_err(|e| format!("Invalid table name: {}", e))?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        db_pool,
        profile_name,
        &request.table_name,
    )
    .await
    .map_err(|e| format!("Table lookup error: {}", e))?;
    let table_def = sqlx::query(
        r#"
        SELECT id, columns, row_display_columns
        FROM table_definitions
        WHERE id = $1
        "#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| format!("Table lookup error: {}", e))?
    .ok_or_else(|| format!("Table '{}' not found", request.table_name))?;
    let table_definition_id: i64 = table_def
        .try_get("id")
        .map_err(|e| format!("Table id read error: {}", e))?;
    let row_display_columns: Vec<String> = table_def
        .try_get("row_display_columns")
        .map_err(|e| format!("Row display columns read error: {}", e))?;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(
        table_def
            .try_get("columns")
            .map_err(|e| format!("Column metadata read error: {}", e))?,
    )
    .map_err(|e| format!("Column parsing error: {}", e))?;
    let column_mappings = load_table_column_mappings(db_pool, table_definition_id, &stored_columns)
        .await
        .map_err(|e| format!("Column mapping lookup error: {}", e))?;
    let internal_columns = load_internal_column_names(db_pool, table_definition_id)
        .await
        .map_err(|e| format!("Internal column lookup error: {e}"))?;
    let row_json = row_json_without_internal_columns(&internal_columns);
    let display_to_physical = display_to_physical_map(&column_mappings);
    let column_sql_types = column_mappings
        .iter()
        .map(|mapping| {
            map_field_type(&mapping.field_type)
                .map(|sql_type| (mapping.display_name.clone(), sql_type))
                .map_err(|error| error.to_string())
        })
        .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
    let option_aliases = crate::catalog::option_aliases::load_output_aliases(
        db_pool,
        table_definition_id,
    )
    .await
    .map_err(|error| error.to_string())?;

    let mut conditions = vec!["deleted = FALSE".to_string()];
    let mut bind_values = Vec::new();

    for filter in &request.column_filters {
        let mut filter = filter.clone();
        filter.value = crate::catalog::option_aliases::resolve_public_output_alias(
            &filter.column_name,
            &filter.value,
            &option_aliases,
        )
        .map_err(|error| error.message().to_string())?;
        if let Some(value) = filter.value2.as_mut() {
            *value = crate::catalog::option_aliases::resolve_public_output_alias(
                &filter.column_name,
                value,
                &option_aliases,
            )
            .map_err(|error| error.message().to_string())?;
        }
        let condition = build_filter_condition(
            &filter,
            &display_to_physical,
            &column_sql_types,
            &mut bind_values,
        )?;
        conditions.push(condition);
    }

    if let Some(text_query) = &request.text_query {
        if !text_query.trim().is_empty() {
            bind_values.push(format!("%{}%", text_query.to_lowercase()));
            if common::alias::canonical_table_name(&request.table_name) == "ledger_accounts" {
                conditions.push(format!(
                    r#"t.id IN (
                        WITH RECURSIVE account_paths AS (
                            SELECT id, parent_account_id, segment::TEXT AS account
                            FROM {qualified_table}
                            WHERE parent_account_id IS NULL AND deleted = FALSE
                            UNION ALL
                            SELECT child.id, child.parent_account_id,
                                   parent.account || '/' || child.segment
                            FROM {qualified_table} child
                            JOIN account_paths parent ON child.parent_account_id = parent.id
                            WHERE child.deleted = FALSE
                        )
                        SELECT id FROM account_paths WHERE LOWER(account) LIKE ${}
                    )"#,
                    bind_values.len()
                ));
            } else {
                conditions.push(format!(
                    "EXISTS (SELECT 1 FROM jsonb_each_text({row_json}) as kv(key, value) WHERE LOWER(value) LIKE ${})",
                    bind_values.len()
                ));
            }
        }
    }

    let where_clause = conditions.join(" AND ");

    let order_clause = if let Some(order_by) = &request.order_by {
        let direction = if request.order_desc.unwrap_or(false) {
            "DESC"
        } else {
            "ASC"
        };
        let sql_order_by = resolve_public_column(order_by, &display_to_physical)?;
        format!("ORDER BY \"{}\" {}", sql_order_by, direction)
    } else {
        "ORDER BY id DESC".to_string()
    };

    let limit_clause = format!("LIMIT {}", request.limit.unwrap_or(100));

    let mut result_columns = vec![
        "id".to_string(),
        format!("{row_json} AS data"),
        "t.created_at AS __system_created_at".to_string(),
    ];
    for (index, mapping) in column_mappings.iter().enumerate() {
        if TemporalType::parse(&mapping.field_type).is_ok() {
            result_columns.push(format!(
                "t.\"{}\" AS __temporal_{}",
                mapping.physical_name, index
            ));
        }
    }
    let sql = format!(
        "SELECT {} FROM {} t WHERE {} {} {}",
        result_columns.join(", "),
        qualified_table,
        where_clause,
        order_clause,
        limit_clause
    );

    let count_sql = format!(
        "SELECT COUNT(*) FROM {} t WHERE {}",
        qualified_table, where_clause
    );

    Ok((
        sql,
        bind_values,
        count_sql,
        column_mappings,
        row_display_columns,
    ))
}

fn row_json_without_internal_columns(
    internal_columns: &std::collections::HashSet<String>,
) -> String {
    if internal_columns.is_empty() {
        return "to_jsonb(t)".to_string();
    }
    let mut columns = internal_columns.iter().collect::<Vec<_>>();
    columns.sort();
    let literals = columns
        .into_iter()
        .map(|column| format!("'{}'", column.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    format!("to_jsonb(t) - ARRAY[{literals}]::TEXT[]")
}

fn build_filter_condition(
    filter: &ColumnFilter,
    display_to_physical: &std::collections::HashMap<String, String>,
    column_sql_types: &std::collections::HashMap<String, String>,
    bind_values: &mut Vec<String>,
) -> Result<String, String> {
    let sql_column_name = resolve_public_column(&filter.column_name, display_to_physical)?;
    let canonical = canonical_alias(&filter.column_name);
    let sql_type = column_sql_types
        .iter()
        .find(|(display_name, _)| canonical_alias(display_name) == canonical)
        .map(|(_, sql_type)| sql_type.as_str())
        .or_else(|| match canonical.as_str() {
            "id" | "row_revision" => Some("BIGINT"),
            "deleted" => Some("BOOLEAN"),
            "created_at" => Some("TIMESTAMPTZ"),
            _ => None,
        })
        .ok_or_else(|| format!("Column '{}' has no searchable SQL type", filter.column_name))?;
    let parameter = |index: usize| format!("(${}::TEXT)::{}", index, sql_type);

    // TODO this needs further check
    let filter_type =
        FilterType::try_from(filter.filter_type).map_err(|_| "Invalid filter type".to_string())?;

    let param_idx = bind_values.len() + 1;

    let condition = match filter_type {
        FilterType::Equals => {
            bind_values.push(filter.value.clone());
            format!("\"{}\" = {}", sql_column_name, parameter(param_idx))
        }
        FilterType::Contains => {
            bind_values.push(format!("%{}%", filter.value));
            format!("\"{}\"::TEXT ILIKE ${}", sql_column_name, param_idx)
        }
        FilterType::StartsWith => {
            bind_values.push(format!("{}%", filter.value));
            format!("\"{}\"::TEXT ILIKE ${}", sql_column_name, param_idx)
        }
        FilterType::EndsWith => {
            bind_values.push(format!("%{}", filter.value));
            format!("\"{}\"::TEXT ILIKE ${}", sql_column_name, param_idx)
        }
        FilterType::Range => {
            let upper_bound = filter
                .value2
                .as_ref()
                .ok_or_else(|| "Range filter requires value2".to_string())?;
            bind_values.push(filter.value.clone());
            bind_values.push(upper_bound.clone());
            format!(
                "\"{}\" BETWEEN {} AND {}",
                sql_column_name,
                parameter(param_idx),
                parameter(param_idx + 1)
            )
        }
        FilterType::GreaterThan => {
            bind_values.push(filter.value.clone());
            format!("\"{}\" > {}", sql_column_name, parameter(param_idx))
        }
        FilterType::LessThan => {
            bind_values.push(filter.value.clone());
            format!("\"{}\" < {}", sql_column_name, parameter(param_idx))
        }
        FilterType::IsNull => {
            format!("\"{}\" IS NULL", sql_column_name)
        }
        FilterType::IsNotNull => {
            format!("\"{}\" IS NOT NULL", sql_column_name)
        }
    };

    Ok(condition)
}

fn resolve_public_column(
    public_name: &str,
    display_to_physical: &std::collections::HashMap<String, String>,
) -> Result<String, String> {
    let canonical = canonical_alias(public_name);
    if let Some((_, physical_name)) = display_to_physical
        .iter()
        .find(|(display_name, _)| canonical_alias(display_name) == canonical)
    {
        return Ok(physical_name.clone());
    }
    if display_to_physical
        .values()
        .any(|physical_name| physical_name == public_name)
    {
        return Err(format!("Column alias '{}' was not found", public_name));
    }
    if is_system_column(&canonical) && !is_internal_column(&canonical) {
        return Ok(canonical);
    }
    Err(format!("Column alias '{}' was not found", public_name))
}

async fn execute_query(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    sql: &str,
    bind_values: &[String],
    column_mappings: &[TableColumnMapping],
    row_display_columns: &[String],
) -> Result<Vec<QueryRow>, Status> {
    let account_projection = super::account_projection::AccountPathProjection::load(
        pool,
        profile_name,
        table_name,
        &physical_to_display_map(column_mappings),
    )
    .await?;
    let resolved = crate::catalog::table_resolution::resolve_visible_table(
        pool,
        profile_name,
        table_name,
    )
    .await?;
    let option_aliases = crate::catalog::option_aliases::load_output_aliases(
        pool,
        resolved.table_definition_id,
    )
    .await?;
    let row_display_columns = account_projection.row_display_columns(row_display_columns);
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));

    for value in bind_values {
        query = query.bind(value);
    }

    let rows = query
        .fetch_all(pool)
        .await
        .map_err(|error| crate::error::internal(format!("Search query failed: {}", error)))?;

    let results = rows
        .into_iter()
        .map(|row| -> Result<QueryRow, Status> {
            let mut raw_json = row
                .try_get::<serde_json::Value, _>("data")
                .map_err(|error| crate::error::internal(format!("Search row read failed: {}", error)))?;
            if let Some(object) = raw_json.as_object_mut() {
                let created_at = row
                    .try_get::<Option<jiff_sqlx::Timestamp>, _>("__system_created_at")
                    .map_err(|error| {
                        crate::error::internal(format!("Search creation time read failed: {}", error))
                    })?;
                object.insert(
                    "created_at".to_string(),
                    created_at
                        .map(|value| serde_json::Value::String(value.to_jiff().to_string()))
                        .unwrap_or(serde_json::Value::Null),
                );
                for (index, mapping) in column_mappings.iter().enumerate() {
                    let Ok(temporal_type) = TemporalType::parse(&mapping.field_type) else {
                        continue;
                    };
                    if object
                        .get(&mapping.physical_name)
                        .is_some_and(|value| !value.is_null())
                    {
                        object.insert(
                            mapping.physical_name.clone(),
                            serde_json::Value::String(read_temporal_text(
                                &row,
                                format!("__temporal_{}", index).as_str(),
                                temporal_type,
                            )?),
                        );
                    }
                }
            }
            let mut remapped_json = remap_row_json_to_display_names(raw_json, column_mappings)
                .map_err(Status::failed_precondition)?;
            let id = row.try_get("id").map_err(|error| {
                crate::error::internal(format!("Search id read failed: {}", error))
            })?;
            account_projection.apply(id, &mut remapped_json)?;
            if let Some(object) = remapped_json.as_object_mut() {
                crate::catalog::option_aliases::expose_json_output_aliases(
                    object,
                    &option_aliases,
                );
            }
            // One value per display column, positionally aligned with them, so a
            // column that is NULL for this row stays visible as an empty slot.
            let row_display_values = row_display_columns
                .iter()
                .map(|column| {
                    remapped_json
                        .get(column)
                        .map(|v| match v {
                            serde_json::Value::String(s) => s.clone(),
                            serde_json::Value::Number(n) => n.to_string(),
                            serde_json::Value::Bool(b) => b.to_string(),
                            _ => String::new(),
                        })
                        .unwrap_or_default()
                })
                .collect();
            Ok(QueryRow {
                id,
                content_json: remapped_json.to_string(),
                row_display_values,
                row_display_columns: row_display_columns.clone(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::{build_filter_condition, resolve_public_column};
    use common::proto::komp_ac::search2::{ColumnFilter, FilterType};
    use std::collections::HashMap;

    #[test]
    fn resolves_an_alias_to_its_real_column_name() {
        let mappings = HashMap::from([("CUSTOMER🙂".to_string(), "1".to_string())]);

        assert_eq!(resolve_public_column("customer", &mappings).unwrap(), "1");
    }

    #[test]
    fn rejects_a_real_column_name_at_the_public_boundary() {
        let mappings = HashMap::from([("customer".to_string(), "column_1".to_string())]);

        assert!(resolve_public_column("column_1", &mappings).is_err());
    }

    #[test]
    fn rejects_account_id_when_account_is_its_public_alias() {
        let mappings = HashMap::from([("account".to_string(), "account_id".to_string())]);
        assert!(resolve_public_column("account_id", &mappings).is_err());
        assert_eq!(resolve_public_column("account", &mappings).unwrap(), "account_id");
    }

    #[test]
    fn accepts_a_public_system_column_explicitly() {
        assert_eq!(
            resolve_public_column("created_at", &HashMap::new()).unwrap(),
            "created_at"
        );
    }

    #[test]
    fn bigint_filters_cast_text_transport_values_to_the_column_type() {
        let mut values = Vec::new();
        let sql = build_filter_condition(
            &ColumnFilter {
                column_name: "adresar".to_string(),
                filter_type: FilterType::Equals as i32,
                value: "12".to_string(),
                value2: None,
            },
            &HashMap::from([("adresar".to_string(), "1".to_string())]),
            &HashMap::from([("adresar".to_string(), "BIGINT".to_string())]),
            &mut values,
        )
        .expect("link filter should build");

        assert_eq!(sql, r#""1" = ($1::TEXT)::BIGINT"#);
        assert_eq!(values, ["12"]);
    }
}

async fn execute_count_query(
    pool: &PgPool,
    sql: &str,
    bind_values: &[String],
) -> Result<i32, sqlx::Error> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));

    for value in bind_values {
        query = query.bind(value);
    }

    let row = query.fetch_one(pool).await?;
    let count: i64 = row.try_get(0)?;

    Ok(count as i32)
}
