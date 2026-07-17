use crate::analytics::AnalyticsRuntime;
use crate::table_script::handlers::dependency_analyzer::{RelationshipHop, ScriptDependencyContext};
use common::proto::komp_ac::table_script::{
    GetScriptDependencyValuesRequest, GetScriptDependencyValuesResponse, ScriptDependencyValue,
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

pub async fn get_script_dependency_values(
    db_pool: &PgPool,
    analytics: &AnalyticsRuntime,
    request: GetScriptDependencyValuesRequest,
) -> Result<GetScriptDependencyValuesResponse, Status> {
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
        r#"SELECT target.table_name AS target_table, dependency.context_info,
                  column_meta.field_type, target.base_currency
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.display_name = dependency.context_info->>'column'
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND dependency.dependency_type = 'related_aggregate'
           ORDER BY dependency.id"#,
    )
        .bind(schema_id)
        .bind(&request.table_name)
        .fetch_all(db_pool)
        .await
        .map_err(|error| Status::internal(format!("Failed to load dependencies: {}", error)))?;
    let mut requested = Vec::new();
    let mut seen = HashSet::new();
    for row in dependency_rows {
        let target_table: String = row
            .try_get("target_table")
            .map_err(|error| Status::internal(format!("Invalid dependency row: {}", error)))?;
        let context: serde_json::Value = row
            .try_get("context_info")
            .map_err(|error| Status::internal(format!("Invalid dependency context: {}", error)))?;
        let field_type: Option<String> = row
            .try_get("field_type")
            .map_err(|error| Status::internal(format!("Invalid aggregate field type: {}", error)))?;
        let base_currency: Option<String> = row
            .try_get("base_currency")
            .map_err(|error| Status::internal(format!("Invalid aggregate currency: {}", error)))?;
        let ScriptDependencyContext::RelatedAggregate {
            operation,
            column,
            via_table,
            path,
        } = serde_json::from_value(context)
            .map_err(|error| Status::internal(format!("Invalid dependency context: {}", error)))?
        else {
            continue;
        };
        let key = (
            operation.clone(),
            target_table.clone(),
            column.clone().unwrap_or_default(),
            via_table.clone(),
        );
        if seen.insert(key) {
            requested.push(RequestedAggregate {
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
    if requested.is_empty() {
        return Ok(GetScriptDependencyValuesResponse { values: Vec::new() });
    }

    let mut immediate = HashMap::new();
    let mut query_indexes = Vec::new();
    let mut expressions = Vec::new();
    let mut money_queries = Vec::new();
    for (index, aggregate) in requested.iter().enumerate() {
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
        let aggregate = &requested[index];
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

    let values = requested
        .into_iter()
        .enumerate()
        .filter_map(|(index, aggregate)| {
            resolved.remove(&index).map(|value| ScriptDependencyValue {
                operation: aggregate.operation,
                target_table: aggregate.target_table,
                column: aggregate.column.unwrap_or_default(),
                via_table: aggregate.via_table,
                value,
            })
        })
        .collect();
    Ok(GetScriptDependencyValuesResponse { values })
}

enum AggregateExpression {
    Immediate(String),
    Missing,
    Sql(String),
    MoneySql(String),
}

fn aggregate_expression(
    request: &GetScriptDependencyValuesRequest,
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
    request: &GetScriptDependencyValuesRequest,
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
