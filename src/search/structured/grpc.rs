// src/search/structured/grpc.rs
use crate::auth::rbac;
use crate::catalog::shared::column_mapping::{
    TableColumnMapping, display_to_physical_map, load_internal_column_names,
    load_table_column_mappings, physical_to_display_map, remap_row_json_to_display_names,
};
use crate::catalog::shared::schema_qualifier::qualify_table_name_for_data;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use crate::tables_data::operations::get_table_data::{Labelled, LinkLabels, display_value};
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
use tonic::{Code, Request, Response, Status};

pub struct Search2Service {
    pub db_pool: PgPool,
}

/// Why a structured search has no query to run.
#[derive(Debug, thiserror::Error)]
enum SearchError {
    /// The request asks for something that cannot be searched.
    #[error("{0}")]
    InvalidRequest(String),
    /// Nothing is wrong with the request. The status keeps its kind and its reference.
    #[error(transparent)]
    Failed(Status),
}

impl From<Status> for SearchError {
    /// What the shared lookups find wrong with a request is an invalid request here too.
    fn from(status: Status) -> Self {
        match status.code() {
            Code::InvalidArgument | Code::NotFound | Code::FailedPrecondition => {
                Self::InvalidRequest(status.message().to_string())
            }
            _ => Self::Failed(status),
        }
    }
}

impl From<SearchError> for Status {
    fn from(error: SearchError) -> Self {
        match error {
            SearchError::InvalidRequest(detail) => crate::i18n::status_args(
                Code::InvalidArgument,
                "server-template-0f790b3396f1",
                &[("detail0", detail)],
            ),
            SearchError::Failed(status) => crate::error::from_error(&status),
        }
    }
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
            build_search_query(&self.db_pool, &req).await?;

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
        .map_err(|e| crate::error::internal_with("Database error", e))?;

        let total_count = execute_count_query(&self.db_pool, &count_sql, &bind_values)
            .await
            .map_err(|e| crate::error::internal_with("Count query error", e))?;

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
    SearchError,
> {
    let profile_name = request.profile_name.trim();
    if profile_name.is_empty() {
        return Err(SearchError::InvalidRequest("profile_name is required".to_string()));
    }

    let qualified_table = qualify_table_name_for_data(db_pool, profile_name, &request.table_name)
        .await
        .map_err(|status| match SearchError::from(status) {
            SearchError::InvalidRequest(detail) => SearchError::InvalidRequest(
                crate::i18n::text_args("server-detail-f176a2f7f30c", &[("detail0", detail)]),
            ),
            failed => failed,
        })?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        profile_name,
        &request.table_name,
    )
    .await?;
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
    .map_err(|e| crate::error::internal_with("Table lookup error", e))?
    .ok_or_else(|| {
        SearchError::InvalidRequest(crate::i18n::text_args(
            "server-detail-5820f1762ac5",
            &[("v0", format!("{}", request.table_name))],
        ))
    })?;
    let table_definition_id = table_def.id;
    let row_display_columns = table_def.row_display_columns;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(table_def.columns)
        .map_err(|e| crate::error::internal_with("Column parsing error", e))?;
    let column_mappings = load_table_column_mappings(db_pool, table_definition_id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal_with("Column mapping lookup error", e))?;
    let internal_columns = load_internal_column_names(db_pool, table_definition_id)
        .await
        .map_err(|e| crate::error::internal_with("Internal column lookup error", e))?;
    let currency_sources = {
        let mut connection = db_pool.acquire().await.map_err(crate::error::database)?;
        crate::column_types::row_currency::CurrencySources::load(&mut connection, table_definition_id, &column_mappings).await?
    };
    let row_json = row_json_without_internal_columns(&internal_columns);
    let display_to_physical = display_to_physical_map(&column_mappings);
    let column_sql_types = column_mappings
        .iter()
        .map(|mapping| {
            field_type_sql(&mapping.field_type)
                .map(|sql_type| (mapping.physical_name.clone(), sql_type))
                .ok_or_else(|| {
                    crate::error::internal(format!("Compound column type '{}' has no SQL type", mapping.field_type))
                })
        })
        .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
    let option_aliases =
        crate::catalog::shared::option_aliases::load_output_aliases(db_pool, table_definition_id)
            .await?;

    let mut conditions = vec!["deleted = FALSE".to_string()];
    let source = crate::catalog::shared::table_source::load(db_pool, table_definition_id).await?;
    if source.has_retirement_columns() {
        let mut conn = db_pool.acquire().await.map_err(crate::error::database)?;
        let view = crate::tables_data::RetirementView::load(&mut conn, table_definition_id, &source)
            .await?;
        conditions.push(format!(
            "NOT EXISTS (SELECT 1 FROM {} retired WHERE retired.id = t.id AND retired.retired_at IS NOT NULL)",
            view.relation,
        ));
    }
    let mut bind_values = Vec::new();

    for filter in &request.column_filters {
        let mut filter = filter.clone();
        filter.value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
            &filter.column_name,
            &filter.value,
            &option_aliases,
        )?;
        if let Some(value) = filter.value2.as_mut() {
            *value = crate::catalog::shared::option_aliases::resolve_public_output_alias(
                &filter.column_name,
                value,
                &option_aliases,
            )?;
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
            if let Some(column) = crate::capabilities::registry()
                .search_text_column(&request.table_name)?
            {
                conditions.push(format!(
                    "LOWER(t.{}) LIKE ${}",
                    crate::catalog::shared::schema_qualifier::quote_identifier(column),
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
    )?);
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
) -> Result<String, SearchError> {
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
            SearchError::InvalidRequest(crate::i18n::text_args(
                "server-detail-6f24c5ecdfd8",
                &[("v0", format!("{}", filter.column_name))],
            ))
        })?;
    let parameter = |index: usize| format!("(${}::TEXT)::{}", index, sql_type);

    // TODO this needs further check
    let filter_type = FilterType::try_from(filter.filter_type)
        .map_err(|_| SearchError::InvalidRequest("Invalid filter type".to_string()))?;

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
                .ok_or_else(|| SearchError::InvalidRequest("Range filter requires value2".to_string()))?;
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
) -> Result<String, SearchError> {
    let canonical = canonical_alias(public_name);
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for (alias, physical) in display_to_physical {
        names.insert(alias, physical)?;
    }
    if let Ok(physical) = names.physical(public_name) {
        return Ok(physical.to_string());
    }
    if display_to_physical
        .values()
        .any(|physical_name| physical_name == public_name)
    {
        return Err(SearchError::InvalidRequest(crate::i18n::text_args(
            "server-template-bc294fec3d82",
            &[("v0", format!("{}", public_name))],
        )));
    }
    if is_system_column(&canonical) && !is_internal_column(&canonical) {
        return Ok(canonical);
    }
    Err(SearchError::InvalidRequest(crate::i18n::text_args(
        "server-template-bc294fec3d82",
        &[("v0", format!("{}", public_name))],
    )))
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
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));

    for value in bind_values {
        query = query.bind(value);
    }

    let rows = query
        .fetch_all(pool)
        .await
        .map_err(|error| crate::error::internal_with("Search query failed", error))?;

    let mut results = rows
        .into_iter()
        .map(|row| -> Result<QueryRow, Status> {
            let mut raw_json = row
                .try_get::<serde_json::Value, _>("data")
                .map_err(|error| {
                    crate::error::internal_with("Search row read failed", error)
                })?;
            if let Some(object) = raw_json.as_object_mut() {
                let created_at = row
                    .try_get::<Option<jiff_sqlx::Timestamp>, _>("__system_created_at")
                    .map_err(|error| {
                        crate::error::internal_with("Search creation time read failed", error)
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
                crate::error::internal_with("Search id read failed", error)
            })?;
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

    let database = crate::db::DatabaseContext::uncached(pool.clone());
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
    use super::{SearchError, build_filter_condition, build_search_query, resolve_public_column};
    use crate::error::{internal_with, reported};
    use common::proto::kompress::search2::{ColumnFilter, FilterType, Search2Request};
    use std::collections::HashMap;
    use tonic::{Code, Status};

    /// The client translates the message from its key and its argument.
    fn assert_invalid_request(error: SearchError, detail: &str) {
        let status = Status::from(error);
        assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
        assert_eq!(status.message(), format!("Query build error: {detail}"));
        assert_eq!(status.metadata().get("kompress-message-key").unwrap(), "server-template-0f790b3396f1");
        let arguments = status.metadata().get_bin("kompress-message-args-bin").unwrap().to_bytes().unwrap();
        let arguments: HashMap<String, String> = serde_json::from_slice(&arguments).unwrap();
        assert_eq!(arguments["detail0"], detail);
    }

    fn assert_reference(status: &Status) {
        let (_, reference) = status.message().split_once("(reference: ").unwrap();
        uuid::Uuid::parse_str(reference.trim_end_matches(')')).unwrap();
    }

    #[test]
    fn an_invalid_filter_is_explained_to_the_client() {
        let columns = HashMap::from([("customer".to_string(), "1".to_string())]);
        let types = HashMap::from([("1".to_string(), "TEXT".to_string())]);
        let filter = |column: &str, filter_type: i32| {
            let filter = ColumnFilter {
                column_name: column.to_string(),
                filter_type,
                value: "a".to_string(),
                value2: None,
            };
            build_filter_condition(&filter, &columns, &types, &mut Vec::new()).unwrap_err()
        };
        assert_invalid_request(
            filter("supplier", FilterType::Equals as i32),
            "Column alias 'supplier' was not found",
        );
        assert_invalid_request(filter("customer", FilterType::Range as i32), "Range filter requires value2");
        assert_invalid_request(filter("customer", 99), "Invalid filter type");
    }

    #[test]
    fn a_failure_of_the_database_keeps_its_kind_and_its_reference() {
        for (error, code) in [
            (reported("42P01", "tabuľka chýba"), Code::Internal),
            (reported("40001", "súbežná zmena"), Code::Aborted),
            (reported("55P03", "zámok nebol voľný včas"), Code::DeadlineExceeded),
            (sqlx::Error::PoolTimedOut, Code::DeadlineExceeded),
        ] {
            let original = internal_with("Table lookup error", error);
            let status = Status::from(SearchError::from(original.clone()));
            assert_eq!(status.code(), code);
            assert_eq!(status.message(), original.message());
        }
    }

    #[test]
    fn ambiguous_stored_aliases_are_no_invalid_request() {
        let columns = HashMap::from([
            ("Customer".to_string(), "1".to_string()),
            ("customer".to_string(), "2".to_string()),
        ]);
        let status = Status::from(resolve_public_column("customer", &columns).unwrap_err());
        assert_eq!(status.code(), Code::Internal);
        assert_reference(&status);
    }

    #[sqlx::test(migrations = false)]
    async fn query_construction_tells_a_wrong_table_from_a_failed_lookup(pool: sqlx::PgPool) {
        let request = |profile: &str| Search2Request {
            profile_name: profile.to_string(),
            table_name: "missing".to_string(),
            ..Default::default()
        };
        // Without its catalog the database fails, whatever was asked for.
        let status = Status::from(build_search_query(&pool, &request("firma")).await.unwrap_err());
        assert_eq!(status.code(), Code::Internal);
        assert!(status.message().contains("SQLSTATE 42P01"), "{}", status.message());
        assert_reference(&status);

        crate::db::migrate(&pool).await.unwrap();
        let error = build_search_query(&pool, &request("firma")).await.unwrap_err();
        assert_invalid_request(error, "Invalid table name: Table not found");
        let error = build_search_query(&pool, &request(" ")).await.unwrap_err();
        assert_invalid_request(error, "profile_name is required");
    }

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
