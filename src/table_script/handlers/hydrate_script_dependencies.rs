use crate::analytics::AnalyticsRuntime;
use crate::table_script::handlers::dependency_analyzer::{RelationshipHop, ScriptDependencyContext};
use common::proto::komp_ac::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse,
    HydratedAggregateValue, HydratedColumnValue,
};
use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use rust_decimal::Decimal;
use rusty_money::{iso, Money};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use tonic::Status;

struct RequestedAggregate {
    operation: String,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    field_type: Option<String>,
    base_currency: Option<String>,
}

struct RequestedColumnDependency {
    target_table: String,
    column: String,
    physical_name: String,
    field_type: String,
    base_currency: Option<String>,
}

pub async fn hydrate_script_dependencies(
    db_pool: &PgPool,
    analytics: &AnalyticsRuntime,
    request: HydrateScriptDependenciesRequest,
) -> Result<HydrateScriptDependenciesResponse, Status> {
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&request.profile_name)
        .fetch_optional(db_pool)
        .await
        .map_err(|error| Status::internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;
    let owner_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE)",
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_one(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Table lookup failed: {}", error)))?;
    if !owner_exists {
        return Err(Status::not_found("Table not found"));
    }

    let dependency_rows = sqlx::query(
        r#"SELECT target.table_name AS target_table, dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name,
                  column_meta.field_type, target.base_currency
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.display_name = dependency.context_info->>'column'
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
    )
        .bind(schema_id)
        .bind(&request.table_name)
        .fetch_all(db_pool)
        .await
        .map_err(|error| Status::internal(format!("Failed to load dependencies: {}", error)))?;
    let mut requested_columns = Vec::new();
    let mut requested_aggregates = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut seen_aggregates = HashSet::new();
    for row in dependency_rows {
        let target_table: String = row
            .try_get("target_table")
            .map_err(|error| Status::internal(format!("Invalid dependency row: {}", error)))?;
        let context: serde_json::Value = row
            .try_get("context_info")
            .map_err(|error| Status::internal(format!("Invalid dependency context: {}", error)))?;
        let dependency_type: String = row
            .try_get("dependency_type")
            .map_err(|error| Status::internal(format!("Invalid dependency type: {}", error)))?;
        let physical_name: Option<String> = row
            .try_get("physical_name")
            .map_err(|error| Status::internal(format!("Invalid dependency column: {}", error)))?;
        let field_type: Option<String> = row
            .try_get("field_type")
            .map_err(|error| Status::internal(format!("Invalid aggregate field type: {}", error)))?;
        let base_currency: Option<String> = row
            .try_get("base_currency")
            .map_err(|error| Status::internal(format!("Invalid aggregate currency: {}", error)))?;
        let context: ScriptDependencyContext = serde_json::from_value(context)
            .map_err(|error| Status::internal(format!("Invalid dependency context: {}", error)))?;
        match (dependency_type.as_str(), context) {
            ("column_access", ScriptDependencyContext::ColumnAccess { column })
                if target_table != request.table_name =>
            {
                if seen_columns.insert((target_table.clone(), column.clone())) {
                    let physical_name = physical_name.ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "Script dependency '{}.{}' has no physical column mapping",
                            target_table, column
                        ))
                    })?;
                    let field_type = field_type.ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "Script dependency '{}.{}' has no field type",
                            target_table, column
                        ))
                    })?;
                    requested_columns.push(RequestedColumnDependency {
                        target_table,
                        column,
                        physical_name,
                        field_type,
                        base_currency,
                    });
                }
            }
            (
                "related_aggregate",
                ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    path,
                },
            ) => {
                let key = (
                    operation.clone(),
                    target_table.clone(),
                    column.clone().unwrap_or_default(),
                    via_table.clone(),
                );
                if seen_aggregates.insert(key) {
                    requested_aggregates.push(RequestedAggregate {
                        operation,
                        target_table,
                        column,
                        via_table,
                        path,
                        field_type,
                        base_currency,
                    });
                }
            }
            _ => {}
        }
    }

    let columns = hydrate_column_values(db_pool, &request, requested_columns).await?;
    if requested_aggregates.is_empty() {
        return Ok(HydrateScriptDependenciesResponse {
            columns,
            aggregates: Vec::new(),
        });
    }

    let mut immediate = HashMap::new();
    let mut query_indexes = Vec::new();
    let mut expressions = Vec::new();
    let mut money_queries = Vec::new();
    for (index, aggregate) in requested_aggregates.iter().enumerate() {
        match aggregate_expression(&request, aggregate)? {
            AggregateExpression::Immediate(value) => {
                immediate.insert(index, value);
            }
            AggregateExpression::Missing => {}
            AggregateExpression::Sql(sql) => {
                expressions.push(format!(
                    "CAST(({}) AS VARCHAR) AS {}",
                    sql,
                    quote_identifier(&format!("value_{}", index))
                ));
                query_indexes.push(index);
            }
            AggregateExpression::MoneySql(sql) => money_queries.push((index, sql)),
        }
    }

    let mut resolved = immediate;
    for (index, sql) in money_queries {
        let aggregate = &requested_aggregates[index];
        let currency = aggregate.base_currency.as_deref().ok_or_else(|| {
            Status::failed_precondition(format!(
                "Money aggregate '{}.{}' has no base currency",
                aggregate.target_table,
                aggregate.column.as_deref().unwrap_or_default()
            ))
        })?;
        let mut result = analytics
            .execute(&request.profile_name, &sql, u32::MAX)
            .await
            .map_err(|error| Status::internal(format!("Money aggregate hydration failed: {}", error)))?;
        let mut values = Vec::new();
        while let Some(batch) = result
            .next_batch()
            .await
            .map_err(|error| Status::internal(format!("Money aggregate hydration failed: {}", error)))?
        {
            let array = batch.column(0);
            for row in 0..array.len() {
                if !array.is_null(row) {
                    values.push(array_value_to_string(array.as_ref(), row).map_err(|error| {
                        Status::internal(format!("Invalid money aggregate value: {}", error))
                    })?);
                }
            }
        }
        if result.truncated() {
            return Err(Status::resource_exhausted(
                "Money aggregate exceeds the analytics row limit",
            ));
        }
        resolved.insert(
            index,
            fold_money_aggregate(&aggregate.operation, currency, values)?,
        );
    }
    if !expressions.is_empty() {
        let sql = format!("SELECT {}", expressions.join(", "));
        let mut result = analytics
            .execute(&request.profile_name, &sql, 1)
            .await
            .map_err(|error| Status::internal(format!("Aggregate hydration failed: {}", error)))?;
        let batch = result
            .next_batch()
            .await
            .map_err(|error| Status::internal(format!("Aggregate hydration failed: {}", error)))?
            .ok_or_else(|| Status::internal("Aggregate hydration returned no row"))?;
        for (column_index, request_index) in query_indexes.into_iter().enumerate() {
            let array = batch.column(column_index);
            if array.is_null(0) {
                resolved.insert(request_index, String::new());
                continue;
            }
            let value = array_value_to_string(array.as_ref(), 0)
                .map_err(|error| Status::internal(format!("Invalid aggregate result: {}", error)))?;
            resolved.insert(request_index, value);
        }
    }

    let aggregates = requested_aggregates
        .into_iter()
        .enumerate()
        .filter_map(|(index, aggregate)| {
            resolved.remove(&index).map(|value| HydratedAggregateValue {
                operation: aggregate.operation,
                target_table: aggregate.target_table,
                column: aggregate.column.unwrap_or_default(),
                via_table: aggregate.via_table,
                value,
                field_type: aggregate.field_type.unwrap_or_default(),
                base_currency: aggregate.base_currency.unwrap_or_default(),
            })
        })
        .collect();
    Ok(HydrateScriptDependenciesResponse {
        columns,
        aggregates,
    })
}

async fn hydrate_column_values(
    db_pool: &PgPool,
    request: &HydrateScriptDependenciesRequest,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut grouped = HashMap::<(String, i64), Vec<RequestedColumnDependency>>::new();
    for column in requested {
        let foreign_key = format!("{}_id", column.target_table);
        let Some(raw_row_id) = request
            .row_data
            .get(&foreign_key)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let row_id = raw_row_id
            .parse::<i64>()
            .map_err(|_| Status::invalid_argument(format!("Invalid '{}'", foreign_key)))?;
        grouped
            .entry((column.target_table.clone(), row_id))
            .or_default()
            .push(column);
    }

    let mut hydrated = Vec::new();
    for ((target_table, row_id), columns) in grouped {
        let selections = columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                format!(
                    "COALESCE({}::TEXT, '') AS {}",
                    quote_identifier(&column.physical_name),
                    quote_identifier(&format!("value_{}", index))
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT {} FROM {}.{} WHERE id = $1 AND deleted = FALSE",
            selections,
            quote_identifier(&request.profile_name),
            quote_identifier(&target_table)
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(row_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| {
                Status::internal(format!(
                    "Failed to hydrate script dependencies from '{}': {}",
                    target_table, error
                ))
            })?
            .ok_or_else(|| {
                Status::not_found(format!(
                    "Related row '{}:{}' required by a script was not found",
                    target_table, row_id
                ))
            })?;

        for (index, column) in columns.into_iter().enumerate() {
            let value: String = row
                .try_get(format!("value_{}", index).as_str())
                .map_err(|error| Status::internal(format!("Invalid hydrated value: {}", error)))?;
            hydrated.push(HydratedColumnValue {
                target_table: column.target_table,
                row_id,
                column: column.column,
                value,
                field_type: column.field_type,
                base_currency: column.base_currency.unwrap_or_default(),
            });
        }
    }
    Ok(hydrated)
}

enum AggregateExpression {
    Immediate(String),
    Missing,
    Sql(String),
    MoneySql(String),
}

fn aggregate_expression(
    request: &HydrateScriptDependenciesRequest,
    aggregate: &RequestedAggregate,
) -> Result<AggregateExpression, Status> {
    if request.row_id <= 0 && aggregate.path.is_empty() {
        return Ok(match pending_current_row_value(request, aggregate)? {
            Some(value) => AggregateExpression::Immediate(value),
            None => AggregateExpression::Missing,
        });
    }

    let (start_id, start_table, path) = if request.row_id > 0 {
        (request.row_id, request.table_name.as_str(), aggregate.path.as_slice())
    } else {
        let Some(first) = aggregate.path.first() else {
            return Ok(AggregateExpression::Missing);
        };
        if first.fk_source_table != first.from_table {
            return Ok(AggregateExpression::Missing);
        }
        let Some(start_value) = request
            .row_data
            .get(&first.fk_column)
            .filter(|value| !value.is_empty())
        else {
            return Ok(AggregateExpression::Missing);
        };
        let start_id = start_value
            .parse::<i64>()
            .map_err(|_| Status::invalid_argument(format!("Invalid '{}'", first.fk_column)))?;
        (start_id, first.to_table.as_str(), &aggregate.path[1..])
    };

    let terminal_alias = format!("t{}", path.len());
    let selected_value = aggregate
        .column
        .as_deref()
        .map(|column| format!(", {}.{} AS value", terminal_alias, quote_identifier(column)))
        .unwrap_or_default();
    let mut reachable = format!(
        "SELECT DISTINCT {}.id{} FROM {} t0",
        terminal_alias,
        selected_value,
        quote_identifier(start_table)
    );
    for (index, hop) in path.iter().enumerate() {
        let current = format!("t{}", index);
        let next = format!("t{}", index + 1);
        let condition = if hop.fk_source_table == hop.from_table {
            format!("{}.id = {}.{}", next, current, quote_identifier(&hop.fk_column))
        } else {
            format!("{}.{} = {}.id", next, quote_identifier(&hop.fk_column), current)
        };
        reachable.push_str(&format!(
            " JOIN {} {} ON {}",
            quote_identifier(&hop.to_table),
            next,
            condition
        ));
    }
    reachable.push_str(&format!(" WHERE t0.id = {}", start_id));

    let expression = match aggregate.operation.as_str() {
        "sum" => "SUM(value)",
        "min" => "MIN(value)",
        "max" => "MAX(value)",
        "count" => "COUNT(value)",
        "count_distinct" => "COUNT(DISTINCT value)",
        "any" => "BOOL_OR(value)",
        "all" => "BOOL_AND(value)",
        "count_rows" => "COUNT(*)",
        "exists" => "COUNT(*) > 0",
        operation => {
            return Err(Status::invalid_argument(format!(
                "Unsupported aggregate operation '{}'",
                operation
            )));
        }
    };
    if aggregate
        .field_type
        .as_deref()
        .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
        && matches!(aggregate.operation.as_str(), "sum" | "min" | "max")
    {
        Ok(AggregateExpression::MoneySql(format!(
            "SELECT CAST(value AS VARCHAR) FROM ({}) reachable WHERE value IS NOT NULL",
            reachable
        )))
    } else {
        Ok(AggregateExpression::Sql(format!(
            "SELECT {} FROM ({}) reachable",
            expression, reachable
        )))
    }
}

fn fold_money_aggregate(
    operation: &str,
    currency_code: &str,
    values: Vec<String>,
) -> Result<String, Status> {
    let currency = iso::find(currency_code).ok_or_else(|| {
        Status::failed_precondition(format!("Invalid money currency: {}", currency_code))
    })?;
    let mut values = values
        .into_iter()
        .map(|value| {
            Decimal::from_str(&value)
                .map(|amount| Money::from_decimal(amount, currency))
                .map_err(|_| Status::internal(format!("Invalid money amount: {}", value)))
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter();
    let result = match operation {
        "sum" => {
            let mut total = Money::from_decimal(Decimal::ZERO, currency);
            for value in values {
                total = total
                    .add(value)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
            }
            Some(total)
        }
        "min" => {
            let Some(mut minimum) = values.next() else {
                return Ok(String::new());
            };
            for value in values {
                if value.lt(&minimum).map_err(|error| Status::invalid_argument(error.to_string()))? {
                    minimum = value;
                }
            }
            Some(minimum)
        }
        "max" => {
            let Some(mut maximum) = values.next() else {
                return Ok(String::new());
            };
            for value in values {
                if value.gt(&maximum).map_err(|error| Status::invalid_argument(error.to_string()))? {
                    maximum = value;
                }
            }
            Some(maximum)
        }
        _ => None,
    };
    result
        .map(|money| money.amount().to_string())
        .ok_or_else(|| Status::invalid_argument(format!("Unsupported money aggregate: {}", operation)))
}

fn pending_current_row_value(
    request: &HydrateScriptDependenciesRequest,
    aggregate: &RequestedAggregate,
) -> Result<Option<String>, Status> {
    if aggregate.operation == "count_rows" {
        return Ok(Some("1".to_string()));
    }
    if aggregate.operation == "exists" {
        return Ok(Some("true".to_string()));
    }
    let value = aggregate
        .column
        .as_deref()
        .and_then(|column| request.row_data.get(column))
        .filter(|value| !value.is_empty());
    match aggregate.operation.as_str() {
        "sum" => Ok(value.cloned()),
        "count" | "count_distinct" => Ok(Some(if value.is_some() { "1" } else { "0" }.to_string())),
        "min" | "max" | "any" | "all" => Ok(value.cloned()),
        operation => Err(Status::invalid_argument(format!(
            "Unsupported aggregate operation '{}'",
            operation
        ))),
    }
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
