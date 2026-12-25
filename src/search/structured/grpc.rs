// src/search/structured/grpc.rs
use crate::auth::rbac;
use crate::catalog::module_tables::table_spec::NavigationPolicy;
use crate::catalog::shared::column_mapping::{
    TableColumnMapping, display_to_physical_map, load_internal_column_names,
    load_table_column_mappings, physical_to_display_map, remap_row_json_to_display_names,
};
use crate::catalog::shared::link_paths::{
    MAX_DEPTH, copied_positions_sql, load_columns, suspension_sql,
};
use crate::catalog::shared::option_aliases::OutputAliases;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use crate::tables_data::operations::get_table_data::{
    Labelled, LinkColumnPlan, LinkLabels, LinkRead, display_value, load_link_column_plans,
    read_link_versions_for_columns,
};
use crate::table_definition::models::field_type_sql;
use common::alias::canonical_alias;
use common::proto::kompress::search2::{
    ColumnFilter, FilterType, Search2Request, Search2Response, search2_response::{Hit, LinkedRow},
    search2_server::Search2,
};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::system_column::{is_internal_column, is_system_column};
use sqlx::PgPool;
use sqlx::Row;
use std::collections::HashMap;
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
        let profile_name = request.get_ref().profile_name.clone();
        let table_name = request.get_ref().table_name.clone();
        let (role, capabilities) = tokio::try_join!(
            rbac::role_of(&self.db_pool, &request),
            crate::capabilities::for_profile(&self.db_pool, &profile_name),
        )?;
        if !capabilities
            .authorize_structured_search_for_selected(
                &self.db_pool,
                &role,
                &profile_name,
                &table_name,
            )
            .await?
        {
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                &profile_name,
                &table_name,
                rbac::action::READ,
            )
            .await?;
        }
        let req = request.into_inner();

        let plan = build_search_plan(&self.db_pool, &req, &capabilities).await.map_err(|e| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-0f790b3396f1",
                &[("detail0", format!("{}", e))],
            )
        })?;

        let (rows, total_count) = match &plan.count_plan {
            CountPlan::Inline => {
                let (rows, inline_total) = execute_query(
                    &self.db_pool,
                    &req.profile_name,
                    &req.table_name,
                    &plan,
                    &capabilities,
                    true,
                )
                .await
                .map_err(|e| crate::error::internal(format!("Database error: {}", e)))?;
                (rows, inline_total.unwrap_or(0))
            }
            CountPlan::NavigationBlocks(table_definition_id) => {
                let table_definition_id = *table_definition_id;
                let (query_res, count_res) = tokio::join!(
                    execute_query(&self.db_pool, &req.profile_name, &req.table_name, &plan, &capabilities, false),
                    execute_navigation_count(&self.db_pool, table_definition_id),
                );
                let (rows, _) = query_res
                    .map_err(|e| crate::error::internal(format!("Database error: {}", e)))?;
                let total_count = count_res
                    .map_err(|e| crate::error::internal(format!("Count query error: {}", e)))?;
                (rows, total_count)
            }
            CountPlan::Query(count_sql) => {
                let (query_res, count_res) = tokio::join!(
                    execute_query(&self.db_pool, &req.profile_name, &req.table_name, &plan, &capabilities, false),
                    execute_count_query(&self.db_pool, count_sql, &plan.bind_values),
                );
                let (rows, _) = query_res
                    .map_err(|e| crate::error::internal(format!("Database error: {}", e)))?;
                let total_count = count_res
                    .map_err(|e| crate::error::internal(format!("Count query error: {}", e)))?;
                (rows, total_count)
            }
        };

        let hits = rows
            .into_iter()
            .map(|row| Hit {
                id: row.id,
                content_json: row.content_json,
                match_info: Some(format!("SQL search on table: {}", req.table_name)),
                row_display_values: row.row_display_values,
                row_display_columns: row.row_display_columns,
                linked_rows: row.linked_rows,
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
    /// The row's values by public name, which its links are read from.
    values: HashMap<String, String>,
    linked_rows: HashMap<String, LinkedRow>,
}

enum CountPlan {
    Inline,
    NavigationBlocks(i64),
    Query(String),
}

struct SearchPlan {
    sql: String,
    bind_values: Vec<String>,
    count_plan: CountPlan,
    resolved: ResolvedTable,
    column_mappings: Vec<TableColumnMapping>,
    row_display_columns: Vec<String>,
    option_aliases: OutputAliases,
    link_columns: Vec<LinkColumnPlan>,
}

async fn build_search_plan(
    db_pool: &PgPool,
    request: &Search2Request,
    _capabilities: &crate::capabilities::CapabilityRegistry,
) -> Result<SearchPlan, String> {
    let profile_name = request.profile_name.trim();
    if profile_name.is_empty() {
        return Err("profile_name is required".to_string());
    }

    let (_, resolved) = tokio::try_join!(
        async {
            crate::catalog::shared::table_resolution::require_data_scope(db_pool, profile_name)
                .await
                .map_err(|e| {
                    crate::i18n::text_args(
                        "server-detail-f176a2f7f30c",
                        &[("detail0", format!("{}", e))],
                    )
                })
        },
        async {
            crate::catalog::shared::table_resolution::resolve_visible_table(
                db_pool,
                profile_name,
                &request.table_name,
            )
            .await
            .map_err(|e| format!("Table lookup error: {}", e))
        },
    )?;
    let table_definition_id = resolved.table_definition_id;
    let (table_def, internal_columns, option_aliases, link_columns, source) = tokio::try_join!(
        async {
            sqlx::query!(
                r#"
                SELECT id, columns, row_display_columns
                FROM table_definitions
                WHERE id = $1 AND deleted = FALSE
                "#,
                table_definition_id,
            )
            .fetch_optional(db_pool)
            .await
            .map_err(|e| format!("Table lookup error: {}", e))?
            .ok_or_else(|| {
                crate::i18n::text_args(
                    "server-detail-5820f1762ac5",
                    &[("v0", format!("{}", request.table_name))],
                )
            })
        },
        async {
            load_internal_column_names(db_pool, table_definition_id)
                .await
                .map_err(|e| format!("Internal column lookup error: {e}"))
        },
        async {
            crate::catalog::shared::option_aliases::load_output_aliases(db_pool, table_definition_id)
                .await
                .map_err(|error| error.to_string())
        },
        async {
            load_link_column_plans(db_pool, table_definition_id)
                .await
                .map_err(|error| error.message().to_string())
        },
        async {
            crate::catalog::shared::table_source::load(db_pool, table_definition_id)
                .await
                .map_err(|error| error.message().to_string())
        },
    )?;
    let row_display_columns = table_def.row_display_columns;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
        .map_err(|e| format!("Column parsing error: {}", e))?;
    let (column_mappings, retirement_view) = tokio::try_join!(
        async {
            load_table_column_mappings(db_pool, table_definition_id, &stored_columns)
                .await
                .map_err(|e| format!("Column mapping lookup error: {}", e))
        },
        async {
            if !source.has_retirement_columns() {
                return Ok(None);
            }
            let mut conn = db_pool.acquire().await.map_err(|error| error.to_string())?;
            crate::tables_data::RetirementView::load(&mut conn, table_definition_id, &source)
                .await
                .map(Some)
                .map_err(|error| error.message().to_string())
        },
    )?;
    let needs_currency_sources = column_mappings
        .iter()
        .any(|mapping| mapping.row_currency.amount_source().is_some());
    let currency_sources = if needs_currency_sources {
        let mut connection = db_pool.acquire().await.map_err(|e| e.to_string())?;
        crate::column_types::row_currency::CurrencySources::load(&mut connection, table_definition_id, &column_mappings).await.map_err(|e| e.to_string())?
    } else {
        crate::column_types::row_currency::CurrencySources::default()
    };
    let row_json = row_json_without_internal_columns(&internal_columns);
    let raw_row_json = raw_row_json_without_internal_columns(&internal_columns);
    let display_to_physical = display_to_physical_map(&column_mappings);
    let column_sql_types = column_mappings
        .iter()
        .map(|mapping| {
            field_type_sql(&mapping.field_type)
                .map(|sql_type| (mapping.physical_name.clone(), sql_type))
                .ok_or_else(|| {
                    format!("Compound column type '{}' has no SQL type", mapping.field_type)
                })
        })
        .collect::<Result<std::collections::HashMap<_, _>, _>>()?;

    let mut conditions = vec!["t.deleted = FALSE".to_string()];
    let qualified_table = source.read_sql();
    let mut retirement_owned = false;
    if let Some(view) = retirement_view {
        retirement_owned = view.owned;
        if !view.owned && source.storage.is_none() {
            conditions.push("t.retired_at IS NULL".to_string());
        } else {
            conditions.push(format!(
                "NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = t.id AND retired.retired_at IS NOT NULL)",
                view.relation,
            ));
        }
    }
    let mut bind_values = Vec::new();
    let mut filtered_physical = Vec::new();

    for filter in &request.column_filters {
        let mut filter = filter.clone();
        filter.value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
            &filter.column_name,
            &filter.value,
            &option_aliases,
        )
        .map_err(|error| error.message().to_string())?;
        if let Some(value) = filter.value2.as_mut() {
            *value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
                &filter.column_name,
                value,
                &option_aliases,
            )
            .map_err(|error| error.message().to_string())?;
        }
        let physical = resolve_public_column(&filter.column_name, &display_to_physical)?;
        filtered_physical.push(physical);
        let condition = build_filter_condition(
            &filter,
            &display_to_physical,
            &column_sql_types,
            &mut bind_values,
        )?;
        conditions.push(condition);
    }

    let mut has_text_query = false;
    let mut text_search_column = None;
    if let Some(text_query) = &request.text_query {
        if !text_query.trim().is_empty() {
            has_text_query = true;
            bind_values.push(format!("%{}%", text_query.to_lowercase()));
            if let Some(column) = crate::capabilities::registry()
                .search_text_column(&request.table_name)
                .map_err(|error| error.message().to_string())?
            {
                text_search_column = Some(column);
                conditions.push(format!(
                    "LOWER(t.{}) LIKE ${}",
                    quote_identifier(column),
                    bind_values.len()
                ));
            } else if source.storage.is_none() {
                let param = bind_values.len();
                let mut parts = Vec::with_capacity(column_mappings.len() + 4);
                parts.push(format!("t.id::TEXT LIKE ${param}"));
                parts.push(format!("t.row_revision::TEXT LIKE ${param}"));
                parts.push(format!("t.deleted::TEXT LIKE ${param}"));
                parts.push(format!("LOWER(to_jsonb(t.created_at) #>> '{{}}') LIKE ${param}"));
                for mapping in &column_mappings {
                    if internal_columns.contains(&mapping.physical_name) {
                        continue;
                    }
                    let col = quote_identifier(&mapping.physical_name);
                    let sql_type = column_sql_types
                        .get(&mapping.physical_name)
                        .map(String::as_str)
                        .unwrap_or("");
                    let predicate = match sql_type {
                        "TEXT" => format!("LOWER(t.{col}) LIKE ${param}"),
                        "BIGINT" | "INTEGER" | "SMALLINT" | "BOOLEAN" | "DATE" => {
                            format!("t.{col}::TEXT LIKE ${param}")
                        }
                        s if s.starts_with("NUMERIC") => format!("t.{col}::TEXT LIKE ${param}"),
                        _ => format!("LOWER(to_jsonb(t.{col}) #>> '{{}}') LIKE ${param}"),
                    };
                    parts.push(predicate);
                }
                conditions.push(format!("({})", parts.join(" OR ")));
            } else {
                conditions.push(format!(
                    "EXISTS (SELECT 1 FROM jsonb_each_text({raw_row_json}) as kv(key, value) WHERE LOWER(value) LIKE ${})",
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

    let limit = request.limit.unwrap_or(100);
    let limit_clause = format!("LIMIT {}", limit);

    let count_plan = if !has_text_query
        && request.column_filters.is_empty()
        && !retirement_owned
        && source.navigation() == NavigationPolicy::Tracked
    {
        CountPlan::NavigationBlocks(table_definition_id)
    } else if has_text_query && text_search_column.is_none() && limit > 0 {
        CountPlan::Inline
    } else {
        let count_relation = if !has_text_query
            && source.link_paths.is_some()
            && source.storage.is_none()
        {
            let cols = filtered_physical.iter().map(String::as_str).collect::<Vec<_>>();
            load_columns(db_pool, table_definition_id, &cols)
                .await
                .map_err(|error| error.message().to_string())?
                .read_sql()
        } else if let Some(column) = text_search_column
            && source.link_paths.is_some()
            && source.storage.is_none()
        {
            let mut cols = filtered_physical.iter().map(String::as_str).collect::<Vec<_>>();
            cols.push(column);
            load_columns(db_pool, table_definition_id, &cols)
                .await
                .map_err(|error| error.message().to_string())?
                .read_sql()
        } else {
            qualified_table.clone()
        };
        CountPlan::Query(format!(
            "SELECT COUNT(*) FROM {} t WHERE {}",
            count_relation, where_clause
        ))
    };

    let mut result_columns = vec![
        "id".to_string(),
        format!("{row_json} AS data"),
        "t.created_at AS __system_created_at".to_string(),
    ];
    if matches!(count_plan, CountPlan::Inline) {
        result_columns.push("COUNT(*) OVER()::BIGINT AS __total_count".to_string());
    }
    // Dates and numbers are read natively and spelled by `column_text`, so
    // money comes back padded like everywhere else.
    for (index, mapping) in column_mappings.iter().enumerate() {
        if reads_natively(&mapping.field_type) {
            result_columns.push(format!(
                "t.\"{}\" AS __typed_{}",
                mapping.physical_name, index
            ));
        }
    }
    result_columns.extend(crate::column_types::row_currency::currency_select_items(
        column_mappings.iter(),
        "t.",
        &currency_sources,
    ).map_err(|e| e.to_string())?);
    if !link_columns.is_empty() {
        for link in &link_columns {
            result_columns.push(format!(
                "t.{} AS {}",
                quote_identifier(&link.version_column),
                quote_identifier(&link.alias),
            ));
        }
        result_columns.push(format!(
            "{} AS __suspended",
            suspension_sql(resolved.schema_id, table_definition_id, "t.id"),
        ));
        let positions_sql = if link_columns
            .iter()
            .any(|link| link.mode == common::proto::kompress::table_definition::LinkMode::Copied)
        {
            copied_positions_sql(table_definition_id, "t.id")
        } else {
            "NULL::JSONB".to_string()
        };
        result_columns.push(format!("{positions_sql} AS __positions"));
    }
    let sql = format!(
        "SELECT {} FROM {} t WHERE {} {} {}",
        result_columns.join(", "),
        qualified_table,
        where_clause,
        order_clause,
        limit_clause
    );

    Ok(SearchPlan {
        sql,
        bind_values,
        count_plan,
        resolved,
        column_mappings,
        row_display_columns,
        option_aliases,
        link_columns,
    })
}

fn raw_row_json_without_internal_columns(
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

fn row_json_without_internal_columns(
    internal_columns: &std::collections::HashSet<String>,
) -> String {
    crate::catalog::shared::table_source::exact_row_json(
        &raw_row_json_without_internal_columns(internal_columns),
    )
}

fn build_filter_condition(
    filter: &ColumnFilter,
    display_to_physical: &std::collections::HashMap<String, String>,
    column_sql_types: &std::collections::HashMap<String, String>,
    bind_values: &mut Vec<String>,
) -> Result<String, String> {
    let sql_column_name = resolve_public_column(&filter.column_name, display_to_physical)?;
    let sql_type = column_sql_types
        .get(&sql_column_name)
        .map(String::as_str)
        .or_else(|| match sql_column_name.as_str() {
            "id" | "row_revision" => Some("BIGINT"),
            "deleted" => Some("BOOLEAN"),
            "created_at" => Some("TIMESTAMPTZ"),
            _ => None,
        })
        .ok_or_else(|| {
            crate::i18n::text_args(
                "server-detail-6f24c5ecdfd8",
                &[("v0", format!("{}", filter.column_name))],
            )
        })?;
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
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for (alias, physical) in display_to_physical {
        names
            .insert(alias, physical)
            .map_err(|error| error.to_string())?;
    }
    if let Ok(physical) = names.physical(public_name) {
        return Ok(physical.to_string());
    }
    if display_to_physical
        .values()
        .any(|physical_name| physical_name == public_name)
    {
        return Err(crate::i18n::text_args(
            "server-template-bc294fec3d82",
            &[("v0", format!("{}", public_name))],
        ));
    }
    if is_system_column(&canonical) && !is_internal_column(&canonical) {
        return Ok(canonical);
    }
    Err(crate::i18n::text_args(
        "server-template-bc294fec3d82",
        &[("v0", format!("{}", public_name))],
    ))
}

async fn execute_query(
    pool: &PgPool,
    profile_name: &str,
    table_name: &str,
    plan: &SearchPlan,
    capabilities: &crate::capabilities::CapabilityRegistry,
    inline_count: bool,
) -> Result<(Vec<QueryRow>, Option<i32>), Status> {
    let column_mappings = &plan.column_mappings;
    let physical_to_display = physical_to_display_map(column_mappings);
    let column_visibility =
        capabilities.column_visibility(&plan.resolved.table_name, column_mappings)?;
    let projection_context = crate::capabilities::PublicProjectionContext {
        profile_name,
        table_name,
        physical_to_display: &physical_to_display,
    };
    let (projections, rows) = tokio::try_join!(
        capabilities.public_projections_for_selected(pool, &projection_context),
        async {
            let mut query = sqlx::query(sqlx::AssertSqlSafe(plan.sql.as_str()));
            for value in &plan.bind_values {
                query = query.bind(value);
            }
            query
                .fetch_all(pool)
                .await
                .map_err(|error| crate::error::internal(format!("Search query failed: {}", error)))
        },
    )?;
    let mut row_display_columns = projections.row_display_columns(&plan.row_display_columns);
    row_display_columns.retain(|column| column_visibility.is_visible(column));

    let inline_total = if inline_count {
        match rows.first() {
            Some(row) => Some(
                row.try_get::<i64, _>("__total_count")
                    .map_err(|error| crate::error::internal(format!("Count read failed: {}", error)))?
                    as i32,
            ),
            None => Some(0),
        }
    } else {
        None
    };

    let mut link_versions: Vec<HashMap<String, LinkRead>> = Vec::with_capacity(rows.len());
    let mut results = rows
        .into_iter()
        .map(|row| -> Result<QueryRow, Status> {
            if !plan.link_columns.is_empty() {
                link_versions.push(read_link_versions_for_columns(
                    &row,
                    &plan.link_columns,
                    "",
                    false,
                )?);
            }
            let mut raw_json = row
                .try_get::<serde_json::Value, _>("data")
                .map_err(|error| {
                    crate::error::internal(format!("Search row read failed: {}", error))
                })?;
            if let Some(object) = raw_json.as_object_mut() {
                let created_at = row
                    .try_get::<Option<jiff_sqlx::Timestamp>, _>("__system_created_at")
                    .map_err(|error| {
                        crate::error::internal(format!(
                            "Search creation time read failed: {}",
                            error
                        ))
                    })?;
                object.insert(
                    "created_at".to_string(),
                    created_at
                        .map(|value| serde_json::Value::String(value.to_jiff().to_string()))
                        .unwrap_or(serde_json::Value::Null),
                );
                for (index, mapping) in column_mappings.iter().enumerate() {
                    if !reads_natively(&mapping.field_type) {
                        continue;
                    }
                    if object
                        .get(&mapping.physical_name)
                        .is_some_and(|value| !value.is_null())
                    {
                        let currency = crate::column_types::row_currency::currency_on_row(
                            &row,
                            &mapping.field_type,
                            mapping.currency.as_deref(),
                            &mapping.row_currency,
                        )?;
                        object.insert(
                            mapping.physical_name.clone(),
                            serde_json::Value::String(column_text(
                                &row,
                                format!("__typed_{}", index).as_str(),
                                &mapping.physical_name,
                                Some(&mapping.field_type),
                                currency.as_deref(),
                                InstantText::Canonical,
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
            projections.apply(id, &mut remapped_json)?;
            if let Some(object) = remapped_json.as_object_mut() {
                for (field, key) in crate::column_types::row_currency::source_currency_fields(column_mappings) {
                    let currency = row.try_get::<Option<String>, _>(crate::column_types::row_currency::currency_alias(key).as_str()).map_err(crate::error::internal)?;
                    object.insert(field.to_owned(), serde_json::Value::String(currency.unwrap_or_default()));
                }
                crate::catalog::shared::option_aliases::expose_json_output_aliases(
                    object,
                    &plan.option_aliases,
                );
                object.retain(|name, _| column_visibility.is_visible(name));
            }
            // One value per display column, positionally aligned with them, so a
            // column that is NULL for this row stays visible as an empty slot.
            let row_display_values = row_display_columns
                .iter()
                .map(|column| remapped_json.get(column).map(json_text).unwrap_or_default())
                .collect();
            let values = remapped_json
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, value)| (name.clone(), json_text(value)))
                .collect();
            Ok(QueryRow {
                id,
                content_json: remapped_json.to_string(),
                row_display_values,
                row_display_columns: row_display_columns.clone(),
                values,
                linked_rows: HashMap::new(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    if !plan.link_columns.is_empty() && !results.is_empty() {
        let database = crate::db::DatabaseContext::uncached(pool.clone());
        let read_plans = crate::catalog::shared::read_plan_cache::read(&database).await;
        let labels = LinkLabels {
            db_pool: &database,
            read_plans: &read_plans,
            profile_name,
            instants: InstantText::Canonical,
        };
        let values = results.iter().map(|row| &row.values).collect::<Vec<_>>();
        let names = labels
            .links_for_columns(
                &plan.link_columns,
                &row_display_columns,
                &values,
                &link_versions,
                Labelled::All,
                MAX_DEPTH,
                false,
            )
            .await?;
        for (row, names) in results.iter_mut().zip(names) {
            for (column, value) in row.row_display_columns.iter().zip(&mut row.row_display_values) {
                *value = display_value(&names, column, value);
            }
            row.linked_rows = names
                .into_iter()
                .map(|(link, row_display_values)| (link, LinkedRow { row_display_values }))
                .collect();
        }
    }

    Ok((results, inline_total))
}

fn json_text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::{build_filter_condition, resolve_public_column};
    use common::proto::kompress::search2::{ColumnFilter, FilterType};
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
        assert_eq!(
            resolve_public_column("account", &mappings).unwrap(),
            "account_id"
        );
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
            &HashMap::from([("1".to_string(), "BIGINT".to_string())]),
            &mut values,
        )
        .expect("link filter should build");

        assert_eq!(sql, r#""1" = ($1::TEXT)::BIGINT"#);
        assert_eq!(values, ["12"]);
    }
}

async fn execute_navigation_count(
    pool: &PgPool,
    table_definition_id: i64,
) -> Result<i32, sqlx::Error> {
    let count = sqlx::query_scalar!(
        r#"SELECT COALESCE(SUM(visible_count), 0)::BIGINT AS "total!"
           FROM public.table_navigation_blocks
           WHERE table_definition_id = $1 AND block_number = -1"#,
        table_definition_id,
    )
    .fetch_one(pool)
    .await?;
    Ok(count as i32)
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
