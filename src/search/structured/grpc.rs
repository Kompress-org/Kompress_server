// src/search/structured/grpc.rs
use crate::auth::rbac;
use crate::catalog::shared::column_mapping::{display_to_physical_map, physical_to_display_map};
use crate::catalog::shared::link_paths::{MAX_DEPTH, copied_positions_sql, suspension_sql};
use crate::catalog::shared::read_plan_cache::ReadPlans;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use crate::db::DatabaseContext;
use crate::table_definition::models::field_type_sql;
use crate::tables_data::operations::get_table_data::{
    Labelled, LinkLabels, LinkRead, TableReadPlan, display_value, load_table_read_plan,
    read_link_versions,
};
use common::alias::canonical_alias;
use common::proto::kompress::search2::{
    ColumnFilter, FilterType, Search2Request, Search2Response, search2_response::{Hit, LinkedRow},
    search2_server::Search2,
};
use common::system_column::{is_internal_column, is_system_column};
use sqlx::PgPool;
use sqlx::Row;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

pub struct Search2Service {
    pub db_pool: PgPool,
}

impl Search2Service {
    pub(crate) fn with_context(db_pool: DatabaseContext) -> CachedSearch2Service {
        CachedSearch2Service { db_pool }
    }
}

pub(crate) struct CachedSearch2Service {
    db_pool: DatabaseContext,
}

#[tonic::async_trait]
impl Search2 for Search2Service {
    async fn search_table(
        &self,
        request: Request<Search2Request>,
    ) -> Result<Response<Search2Response>, Status> {
        let db = DatabaseContext::uncached(self.db_pool.clone());
        search_table_with_context(&db, request).await
    }
}

#[tonic::async_trait]
impl Search2 for CachedSearch2Service {
    async fn search_table(
        &self,
        request: Request<Search2Request>,
    ) -> Result<Response<Search2Response>, Status> {
        search_table_with_context(&self.db_pool, request).await
    }
}

fn invalid_search_argument(detail: impl std::fmt::Display) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-0f790b3396f1",
        &[("detail0", format!("{}", detail))],
    )
}

async fn search_table_with_context(
    db_pool: &DatabaseContext,
    request: Request<Search2Request>,
) -> Result<Response<Search2Response>, Status> {
    let role = rbac::role_of(db_pool, &request).await?;
    if !crate::capabilities::registry()
        .authorize_structured_search(
            db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?
    {
        rbac::authorize_table_for_role(
            db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            rbac::action::READ,
        )
        .await?;
    }
    let req = request.into_inner();
    let profile_name = req.profile_name.trim();
    if profile_name.is_empty() {
        return Err(invalid_search_argument("profile_name is required"));
    }

    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        profile_name,
        &req.table_name,
    )
    .await
    .map_err(|e| invalid_search_argument(format!("Table lookup error: {}", e)))?;
    let plan = read_plans
        .load(resolved.table_definition_id, || {
            load_table_read_plan(db_pool, resolved)
        })
        .await
        .map_err(invalid_search_argument)?;

    let prepared = build_search_query(&plan, &req).map_err(invalid_search_argument)?;
    let (rows, total_count) = tokio::try_join!(
        async {
            execute_query(
                db_pool,
                &read_plans,
                profile_name,
                &plan,
                &prepared.sql,
                &prepared.bind_values,
            )
            .await
            .map_err(|e| crate::error::internal(format!("Database error: {}", e)))
        },
        execute_count(
            db_pool,
            &read_plans,
            &plan.resolved,
            &prepared.count_mode,
            &prepared.bind_values,
        ),
    )?;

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

enum CountMode {
    NavigationTotal,
    Sql(String),
}

struct PreparedSearchQuery {
    sql: String,
    bind_values: Vec<String>,
    count_mode: CountMode,
}

fn build_search_query(
    plan: &TableReadPlan,
    request: &Search2Request,
) -> Result<PreparedSearchQuery, String> {
    let row_json = row_json_without_internal_columns(&plan.internal_columns);
    let display_to_physical = display_to_physical_map(&plan.column_mappings);
    let column_sql_types = plan
        .column_mappings
        .iter()
        .map(|mapping| {
            field_type_sql(&mapping.field_type)
                .map(|sql_type| (mapping.physical_name.clone(), sql_type))
                .ok_or_else(|| {
                    format!("Compound column type '{}' has no SQL type", mapping.field_type)
                })
        })
        .collect::<Result<HashMap<_, _>, _>>()?;

    let mut conditions = vec!["deleted = FALSE".to_string()];
    if let Some(retirement) = &plan.retirement_relation {
        conditions.push(format!(
            "NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = t.id AND retired.retired_at IS NOT NULL)",
            retirement,
        ));
    }
    let mut bind_values = Vec::new();
    let mut has_filters = false;
    let mut uses_virtual_filter = false;

    for filter in &request.column_filters {
        has_filters = true;
        let mut filter = filter.clone();
        filter.value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
            &filter.column_name,
            &filter.value,
            &plan.option_aliases,
        )
        .map_err(|error| error.message().to_string())?;
        if let Some(value) = filter.value2.as_mut() {
            *value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
                &filter.column_name,
                value,
                &plan.option_aliases,
            )
            .map_err(|error| error.message().to_string())?;
        }
        let sql_column_name = resolve_public_column(&filter.column_name, &display_to_physical)?;
        if plan.virtual_columns.contains(&sql_column_name) {
            uses_virtual_filter = true;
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
            has_filters = true;
            bind_values.push(format!("%{}%", text_query.to_lowercase()));
            if let Some(column) = crate::capabilities::registry()
                .search_text_column(&request.table_name)
                .map_err(|error| error.message().to_string())?
            {
                if plan.virtual_columns.contains(column) {
                    uses_virtual_filter = true;
                }
                conditions.push(format!(
                    "LOWER(t.{}) LIKE ${}",
                    quote_identifier(column),
                    bind_values.len()
                ));
            } else {
                uses_virtual_filter = true;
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
    // Dates and numbers are read natively and spelled by `column_text`, so
    // money comes back padded like everywhere else.
    for (index, mapping) in plan.column_mappings.iter().enumerate() {
        if reads_natively(&mapping.field_type) {
            result_columns.push(format!(
                "t.\"{}\" AS __typed_{}",
                mapping.physical_name, index
            ));
        }
    }
    result_columns.extend(
        crate::column_types::row_currency::currency_select_items(
            plan.column_mappings.iter(),
            "t.",
            &plan.currency_sources,
        )
        .map_err(|e| e.to_string())?,
    );
    if !plan.link_columns.is_empty() {
        for link in &plan.link_columns {
            result_columns.push(format!(
                "t.{} AS {}",
                quote_identifier(&link.version_column),
                quote_identifier(&link.alias),
            ));
        }
        result_columns.push(format!(
            "{} AS __suspended",
            suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "t.id"),
        ));
        result_columns.push(format!(
            "{} AS __positions",
            copied_positions_sql(plan.resolved.table_definition_id, "t.id"),
        ));
    }

    let sql = format!(
        "SELECT {} FROM {} t WHERE {} {} {}",
        result_columns.join(", "),
        plan.qualified_table,
        where_clause,
        order_clause,
        limit_clause
    );

    let count_mode = if !has_filters {
        CountMode::NavigationTotal
    } else if !uses_virtual_filter {
        CountMode::Sql(format!(
            "SELECT COUNT(*) FROM {} t WHERE {}",
            plan.base_read_sql, where_clause
        ))
    } else {
        CountMode::Sql(format!(
            "SELECT COUNT(*) FROM {} t WHERE {}",
            plan.qualified_table, where_clause
        ))
    };

    Ok(PreparedSearchQuery {
        sql,
        bind_values,
        count_mode,
    })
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

fn remap_row_json_with_map(
    value: serde_json::Value,
    physical_to_display: &HashMap<String, String>,
) -> Result<serde_json::Value, String> {
    match value {
        serde_json::Value::Object(object) => {
            let mut remapped = serde_json::Map::with_capacity(object.len());
            for (key, value) in object {
                if is_internal_column(&key) {
                    continue;
                }
                let final_key = match physical_to_display.get(&key) {
                    Some(display_name) => display_name.clone(),
                    None if is_system_column(&key) => key,
                    None => {
                        return Err("A table column has no public alias mapping".to_string());
                    }
                };
                remapped.insert(final_key, value);
            }
            Ok(serde_json::Value::Object(remapped))
        }
        other => Ok(other),
    }
}

async fn execute_query(
    db_pool: &DatabaseContext,
    read_plans: &ReadPlans,
    profile_name: &str,
    plan: &TableReadPlan,
    sql: &str,
    bind_values: &[String],
) -> Result<Vec<QueryRow>, Status> {
    let physical_to_display = physical_to_display_map(&plan.column_mappings);
    let source_currency_fields: Vec<(&str, String)> =
        crate::column_types::row_currency::source_currency_fields(&plan.column_mappings)
            .into_iter()
            .map(|(field, key)| (field, crate::column_types::row_currency::currency_alias(key)))
            .collect();
    let mut row_display_columns = plan
        .public_projection_display_columns
        .clone()
        .unwrap_or_else(|| plan.row_display_columns.clone());
    row_display_columns.retain(|column| plan.column_visibility.is_visible(column));
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()));

    for value in bind_values {
        query = query.bind(value);
    }

    let rows = query
        .fetch_all(db_pool)
        .await
        .map_err(|error| crate::error::internal(format!("Search query failed: {}", error)))?;

    struct PendingQueryRow {
        id: i64,
        remapped_json: serde_json::Value,
        source_currencies: Vec<(String, String)>,
        link_versions: HashMap<String, LinkRead>,
    }

    let mut pending = Vec::with_capacity(rows.len());
    for row in rows {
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
            for (index, mapping) in plan.column_mappings.iter().enumerate() {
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
        let remapped_json = remap_row_json_with_map(raw_json, &physical_to_display)
            .map_err(Status::failed_precondition)?;
        let id: i64 = row.try_get("id").map_err(|error| {
            crate::error::internal(format!("Search id read failed: {}", error))
        })?;
        let mut source_currencies = Vec::with_capacity(source_currency_fields.len());
        for (field, alias) in &source_currency_fields {
            let currency = row
                .try_get::<Option<String>, _>(alias.as_str())
                .map_err(crate::error::internal)?;
            source_currencies.push(((*field).to_owned(), currency.unwrap_or_default()));
        }
        let link_versions = read_link_versions(&row, plan, "", false)?;
        pending.push(PendingQueryRow {
            id,
            remapped_json,
            source_currencies,
            link_versions,
        });
    }

    if !plan.value_bindings.is_empty() && !pending.is_empty() {
        let mut json_objects: Vec<(i64, &mut serde_json::Map<String, serde_json::Value>)> =
            Vec::with_capacity(pending.len());
        for item in &mut pending {
            if let Some(object) = item.remapped_json.as_object_mut() {
                json_objects.push((item.id, object));
            }
        }
        plan.value_bindings
            .expose_json_outputs(db_pool, profile_name, &mut json_objects)
            .await?;
    }

    let mut results = Vec::with_capacity(pending.len());
    let mut all_link_versions = Vec::with_capacity(pending.len());
    for mut item in pending {
        if let Some(object) = item.remapped_json.as_object_mut() {
            for (field, currency) in item.source_currencies {
                object.insert(field, serde_json::Value::String(currency));
            }
            crate::catalog::shared::option_aliases::expose_json_output_aliases(
                object,
                &plan.option_aliases,
            );
            object.retain(|name, _| plan.column_visibility.is_visible(name));
        }
        // One value per display column, positionally aligned with them, so a
        // column that is NULL for this row stays visible as an empty slot.
        let row_display_values = row_display_columns
            .iter()
            .map(|column| {
                item.remapped_json
                    .get(column)
                    .map(json_text)
                    .unwrap_or_default()
            })
            .collect();
        let values = item
            .remapped_json
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, value)| (name.clone(), json_text(value)))
            .collect();
        all_link_versions.push(item.link_versions);
        results.push(QueryRow {
            id: item.id,
            content_json: item.remapped_json.to_string(),
            row_display_values,
            row_display_columns: row_display_columns.clone(),
            values,
            linked_rows: HashMap::new(),
        });
    }

    if !plan.link_columns.is_empty() && !results.is_empty() {
        let labels = LinkLabels {
            db_pool,
            read_plans,
            profile_name,
            instants: InstantText::Canonical,
        };
        let values = results.iter().map(|row| &row.values).collect::<Vec<_>>();
        let names = labels
            .links(
                plan,
                &values,
                &all_link_versions,
                Labelled::All,
                MAX_DEPTH,
                false,
            )
            .await?;
        for (row, names) in results.iter_mut().zip(names) {
            for (column, value) in row
                .row_display_columns
                .iter()
                .zip(&mut row.row_display_values)
            {
                *value = display_value(&names, column, value);
            }
            row.linked_rows = names
                .into_iter()
                .map(|(link, row_display_values)| (link, LinkedRow { row_display_values }))
                .collect();
        }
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

async fn execute_count(
    db_pool: &DatabaseContext,
    read_plans: &ReadPlans,
    resolved: &crate::catalog::shared::table_resolution::ResolvedTable,
    count_mode: &CountMode,
    bind_values: &[String],
) -> Result<i32, Status> {
    match count_mode {
        CountMode::NavigationTotal => {
            let source = read_plans
                .load_navigation(resolved.table_definition_id, || {
                    crate::tables_data::navigation_index::NavigationSource::load(db_pool, resolved)
                })
                .await?;
            let total = crate::tables_data::navigation_index::visible_total(db_pool, &source)
                .await
                .map_err(|e| crate::error::internal(format!("Count query error: {}", e)))?;
            Ok(total as i32)
        }
        CountMode::Sql(sql) => execute_count_query(db_pool, sql, bind_values)
            .await
            .map_err(|e| crate::error::internal(format!("Count query error: {}", e))),
    }
}

async fn execute_count_query(
    pool: &PgPool,
    sql: &str,
    bind_values: &[String],
) -> Result<i32, sqlx::Error> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()));

    for value in bind_values {
        query = query.bind(value);
    }

    let row = query.fetch_one(pool).await?;
    let count: i64 = row.try_get(0)?;

    Ok(count as i32)
}
