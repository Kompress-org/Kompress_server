// src/search/structured/grpc.rs
use crate::auth::rbac;
use crate::catalog::shared::column_mapping::{
    TableColumnMapping, display_to_physical_map, load_internal_column_names,
    load_table_column_mappings, physical_to_display_map, remap_row_json_to_display_names,
};
use crate::catalog::shared::schema_qualifier::qualify_table_name_for_data;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use crate::tables_data::operations::get_table_data::{Labelled, LinkLabels, calculated_columns, display_value};
use crate::table_definition::models::field_type_sql;
use common::alias::canonical_alias;
use common::proto::kompress::search2::{
    ColumnFilter, FilterType, Search2Request, Search2Response, search2_response::{Hit, LinkedRow},
    search2_server::Search2,
};
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::tables_data::{FieldState, ValueOverride};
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
        let role = rbac::role_of(&self.db_pool, &request).await?;
        if !crate::capabilities::registry()
            .authorize_structured_search(
                &self.db_pool,
                &role,
                &request.get_ref().profile_name,
                &request.get_ref().table_name,
            )
            .await?
        {
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                &request.get_ref().profile_name,
                &request.get_ref().table_name,
                rbac::action::READ,
            )
            .await?;
        }
        let req = request.into_inner();

        let (sql, bind_values, count_sql, column_mappings, row_display_columns) =
            build_search_query(&self.db_pool, &req).await.map_err(|e| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-0f790b3396f1",
                    &[("detail0", format!("{}", e))],
                )
            })?;

        let rows = execute_query(
            &self.db_pool,
            &role,
            &req,
            &sql,
            &bind_values,
            &column_mappings,
            &row_display_columns,
        )
        .await?;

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
                linked_rows: row.linked_rows,
                field_states: row.field_states,
                value_overrides: row.value_overrides,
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
    field_states: HashMap<String, FieldState>,
    value_overrides: Vec<ValueOverride>,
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
        .map_err(|e| {
            crate::i18n::text_args(
                "server-detail-f176a2f7f30c",
                &[("detail0", format!("{}", e))],
            )
        })?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        profile_name,
        &request.table_name,
    )
    .await
    .map_err(|e| format!("Table lookup error: {}", e))?;
    let table_def = sqlx::query!(
        r#"
        SELECT id, columns, row_display_columns
        FROM table_definitions
        WHERE id = $1 AND deleted = FALSE
        "#,
        resolved.table_definition_id,
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| format!("Table lookup error: {}", e))?
    .ok_or_else(|| {
        crate::i18n::text_args(
            "server-detail-5820f1762ac5",
            &[("v0", format!("{}", request.table_name))],
        )
    })?;
    let table_definition_id = table_def.id;
    let row_display_columns = table_def.row_display_columns;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
        .map_err(|e| format!("Column parsing error: {}", e))?;
    let column_mappings = load_table_column_mappings(db_pool, table_definition_id, &stored_columns)
        .await
        .map_err(|e| format!("Column mapping lookup error: {}", e))?;
    let internal_columns = load_internal_column_names(db_pool, table_definition_id)
        .await
        .map_err(|e| format!("Internal column lookup error: {e}"))?;
    let currency_sources = {
        let mut connection = db_pool.acquire().await.map_err(|e| e.to_string())?;
        crate::column_types::row_currency::CurrencySources::load(&mut connection, table_definition_id, &column_mappings).await.map_err(|e| e.to_string())?
    };
    let row_json = row_json_without_internal_columns(&internal_columns);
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
    let option_aliases =
        crate::catalog::shared::option_aliases::load_output_aliases(db_pool, table_definition_id)
            .await
            .map_err(|error| error.to_string())?;

    let mut conditions = vec!["deleted = FALSE".to_string()];
    let source = crate::catalog::shared::table_source::load(db_pool, table_definition_id)
        .await
        .map_err(|error| error.message().to_string())?;
    if source.has_retirement_columns() {
        let mut conn = db_pool.acquire().await.map_err(|error| error.to_string())?;
        let view = crate::tables_data::RetirementView::load(&mut conn, table_definition_id, &source)
            .await.map_err(|error| error.message().to_string())?;
        conditions.push(format!(
            "NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = t.id AND retired.retired_at IS NOT NULL)",
            view.relation,
        ));
    }
    // A row whose value still waits has nothing to compare. Keep it in view,
    // so it can be found and completed.
    let (waiting, lookup_links) = {
        let mut connection = db_pool.acquire().await.map_err(|e| e.to_string())?;
        let waiting = crate::table_script::live::unavailable_columns(&mut connection, table_definition_id)
            .await.map_err(|error| error.message().to_string())?
            .into_iter().filter(|field| field.waits()).map(|field| field.physical)
            .collect::<std::collections::HashSet<_>>();
        let links = if waiting.is_empty() { Default::default() } else {
            crate::table_script::live::lookup_links(&mut connection, table_definition_id)
                .await.map_err(|error| error.message().to_string())?
        };
        (waiting, links)
    };
    let waits = |physical: &str| waiting.contains(physical).then(|| {
        let link = lookup_links.get(physical).map_or("NULL".to_string(), |link| format!("t.\"{link}\""));
        format!("public.value_waits({table_definition_id}, t.id, '{physical}', {link}::BIGINT)")
    });
    let mut bind_values = Vec::new();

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
        let condition = build_filter_condition(
            &filter,
            &display_to_physical,
            &column_sql_types,
            &mut bind_values,
        )?;
        let physical = resolve_public_column(&filter.column_name, &display_to_physical)?;
        conditions.push(match waits(&physical) {
            Some(waits) => format!("({condition} OR {waits})"),
            None => condition,
        });
    }

    if let Some(text_query) = &request.text_query {
        if !text_query.trim().is_empty() {
            bind_values.push(format!("%{}%", text_query.to_lowercase()));
            if let Some(column) = crate::capabilities::registry()
                .search_text_column(&request.table_name)
                .map_err(|error| error.message().to_string())?
            {
                conditions.push(format!(
                    "LOWER(t.{}) LIKE ${}",
                    crate::catalog::shared::schema_qualifier::quote_identifier(column),
                    bind_values.len()
                ));
            } else {
                conditions.push(format!(
                    "EXISTS (SELECT 1 FROM jsonb_each_text({row_json}) AS kv(key, value)
                     WHERE LOWER(value) LIKE ${}
                         AND NOT EXISTS (SELECT 1 FROM table_row_waiting w
                                         WHERE w.table_definition_id = {table_definition_id}
                                             AND w.row_id = t.id AND w.target_column = kv.key))",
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
        match waits(&sql_order_by) {
            Some(waits) => format!("ORDER BY {waits}, \"{sql_order_by}\" {direction}"),
            None => format!("ORDER BY \"{}\" {}", sql_order_by, direction),
        }
    } else {
        "ORDER BY id DESC".to_string()
    };

    let limit_clause = format!("LIMIT {}", request.limit.unwrap_or(100));

    let mut result_columns = vec![
        "id".to_string(),
        format!("{row_json} AS data"),
        "t.created_at AS __system_created_at".to_string(),
    ];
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
        return crate::catalog::shared::table_source::exact_row_json("to_jsonb(t)");
    }
    let mut columns = internal_columns.iter().collect::<Vec<_>>();
    columns.sort();
    let literals = columns
        .into_iter()
        .map(|column| format!("'{}'", column.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    crate::catalog::shared::table_source::exact_row_json(&format!(
        "to_jsonb(t) - ARRAY[{literals}]::TEXT[]"
    ))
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
    role: &str,
    request: &Search2Request,
    sql: &str,
    bind_values: &[String],
    column_mappings: &[TableColumnMapping],
    row_display_columns: &[String],
) -> Result<Vec<QueryRow>, Status> {
    let profile_name = request.profile_name.trim();
    let table_name = request.table_name.as_str();
    let physical_to_display = physical_to_display_map(column_mappings);
    let projections = crate::capabilities::registry()
        .public_projections(
            pool,
            &crate::capabilities::PublicProjectionContext {
                profile_name,
                table_name,
                physical_to_display: &physical_to_display,
            },
        )
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        pool,
        profile_name,
        table_name,
    )
    .await?;
    let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        pool,
        resolved.table_definition_id,
    )
    .await?;
    let column_visibility = crate::capabilities::for_profile(pool, profile_name)
        .await?
        .column_visibility(&resolved.table_name, column_mappings)?;
    let mut row_display_columns = projections.row_display_columns(row_display_columns);
    row_display_columns.retain(|column| column_visibility.is_visible(column));
    let database = crate::db::DatabaseContext::uncached(pool.clone());
    let table = resolved.table_definition_id;
    let readable = crate::tables_data::grpc::readable_link_targets(&database, role, table).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(crate::error::internal)?;
    if request.order_by.is_some() || !request.column_filters.is_empty() {
        let aliases = display_to_physical_map(column_mappings);
        let unavailable = crate::table_script::live::unavailable_columns(&mut tx, table).await?;
        for column in request.order_by.iter().chain(request.column_filters.iter().map(|filter| &filter.column_name)) {
            let physical = resolve_public_column(column, &aliases).map_err(Status::invalid_argument)?;
            if let Some(issue) = unavailable.iter().find(|field| !field.waits() && field.physical == physical) {
                return Err(Status::failed_precondition(issue.message()));
            }
        }
    }
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));

    for value in bind_values {
        query = query.bind(value);
    }

    let rows = query
        .fetch_all(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Search query failed: {}", error)))?;

    let ids = rows.iter().map(|row| row.try_get::<i64, _>("id"))
        .collect::<Result<Vec<_>, _>>().map_err(crate::error::internal)?;
    let mut overrides = crate::tables_data::operations::value_overrides::warnings_for_rows(
        &mut tx, table, &ids,
    ).await?;
    // On ordinary tables, a page without waiting cells needs no per-row queries.
    let calculate = if crate::table_script::live::is_live(&mut tx, table, None).await? {
        ids
    } else {
        sqlx::query_scalar(
            "SELECT DISTINCT row_id FROM table_row_waiting
             WHERE table_definition_id = $1 AND row_id = ANY($2)",
        ).bind(table).bind(&ids).fetch_all(&mut *tx).await.map_err(crate::error::internal)?
    };
    let mut computed = HashMap::new();
    for id in calculate {
        computed.insert(id, calculated_columns(
            &mut tx, table, column_mappings, id, None, Some(&readable),
        ).await?);
    }
    tx.commit().await.map_err(crate::error::internal)?;

    let mut results = rows
        .into_iter()
        .map(|row| -> Result<QueryRow, Status> {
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
            let (calculated, mut field_states) = computed.remove(&id).unwrap_or_default();
            if let Some(object) = remapped_json.as_object_mut() {
                for (column, value) in calculated {
                    if let Some(cell) = object.get_mut(&column) {
                        *cell = if value.is_empty() {
                            serde_json::Value::Null
                        } else {
                            serde_json::Value::String(value)
                        };
                    }
                }
            }
            projections.apply(id, &mut remapped_json)?;
            if let Some(object) = remapped_json.as_object_mut() {
                for (field, key) in crate::column_types::row_currency::source_currency_fields(column_mappings) {
                    let currency = row.try_get::<Option<String>, _>(crate::column_types::row_currency::currency_alias(key).as_str()).map_err(crate::error::internal)?;
                    object.insert(field.to_owned(), serde_json::Value::String(currency.unwrap_or_default()));
                }
                crate::catalog::shared::option_aliases::expose_json_output_aliases(
                    object,
                    &option_aliases,
                );
                object.retain(|name, _| column_visibility.is_visible(name));
            }
            let mut value_overrides = overrides.remove(&id).unwrap_or_default();
            field_states.retain(|column, _| remapped_json.get(column).is_some());
            value_overrides.retain(|warning| remapped_json.get(&warning.column).is_some());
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
                field_states,
                value_overrides,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let read_plans = crate::catalog::shared::read_plan_cache::read(&database).await;
    let labels = LinkLabels {
        db_pool: &database,
        read_plans: &read_plans,
        profile_name,
        instants: InstantText::Canonical,
    };
    let values = results.iter().map(|row| &row.values).collect::<Vec<_>>();
    let names = labels.of_rows(resolved, &values, Labelled::All).await?;
    for (row, names) in results.iter_mut().zip(names) {
        for (column, value) in row.row_display_columns.iter().zip(&mut row.row_display_values) {
            *value = display_value(&names, column, value);
        }
        row.linked_rows = names
            .into_iter()
            .map(|(link, row_display_values)| (link, LinkedRow { row_display_values }))
            .collect();
    }

    Ok(results)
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
