use crate::steel::server::{ScriptValue, aggregate_dependency_value};
use crate::table_script::handlers::dependency_analyzer::{RelationshipHop, ScriptDependencyContext};
use common::proto::komp_ac::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse,
    HydratedAggregateValue, HydratedColumnValue, HydratedFxRate,
};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;
use crate::fx::{currency, resolve_rate_with_connection};

struct RequestedAggregate {
    operation: String,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    physical_name: Option<String>,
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
    request: HydrateScriptDependenciesRequest,
) -> Result<HydrateScriptDependenciesResponse, Status> {
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|error| Status::internal(format!("Failed to start hydration: {}", error)))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            Status::internal(format!("Failed to configure hydration snapshot: {}", error))
        })?;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&request.profile_name)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| Status::internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;
    let owner_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE)",
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_one(&mut *transaction)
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
        .fetch_all(&mut *transaction)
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
                        physical_name,
                        field_type,
                        base_currency,
                    });
                }
            }
            _ => {}
        }
    }

    let columns = hydrate_column_values(&mut transaction, &request, requested_columns).await?;
    let mut aggregates = Vec::with_capacity(requested_aggregates.len());
    for aggregate in requested_aggregates {
        let value = aggregate_dependency_value(
            &mut transaction,
            &request.profile_name,
            &request.table_name,
            (request.row_id > 0).then_some(request.row_id),
            &request.row_data,
            &aggregate.target_table,
            &aggregate.operation,
            aggregate.column.as_deref(),
            &aggregate.path,
            aggregate.field_type.as_deref(),
            aggregate.base_currency.as_deref(),
            aggregate.physical_name.as_deref(),
        )
        .await?;
        let value = match value {
            ScriptValue::Plain(value) => value,
            ScriptValue::Money(value) => value.amount().to_string(),
        };
        aggregates.push(HydratedAggregateValue {
            operation: aggregate.operation,
            target_table: aggregate.target_table,
            column: aggregate.column.unwrap_or_default(),
            via_table: aggregate.via_table,
            value,
            field_type: aggregate.field_type.unwrap_or_default(),
            base_currency: aggregate.base_currency.unwrap_or_default(),
        });
    }
    let fx_dependency_rows = sqlx::query(
        r#"SELECT DISTINCT dependency.from_currency, dependency.to_currency,
                  dependency.source, dependency.as_of_date
           FROM table_scripts script
           JOIN script_fx_dependencies dependency ON dependency.script_id = script.id
           WHERE script.schema_id = $1 AND script.target_table = $2
           ORDER BY dependency.from_currency, dependency.to_currency,
                    dependency.source, dependency.as_of_date"#,
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| Status::internal(format!("Failed to load FX dependencies: {}", error)))?;
    let mut fx_rates = Vec::with_capacity(fx_dependency_rows.len());
    for row in fx_dependency_rows {
        let from_currency: String = row
            .try_get("from_currency")
            .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
        let to_currency: String = row
            .try_get("to_currency")
            .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
        let source: String = row
            .try_get("source")
            .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
        let as_of_date: Option<chrono::NaiveDate> = row
            .try_get("as_of_date")
            .map_err(|error| Status::internal(format!("Invalid FX dependency: {}", error)))?;
        let rate = resolve_rate_with_connection(
            &mut *transaction,
            &source,
            as_of_date,
            currency(&from_currency)
                .map_err(|error| Status::failed_precondition(error.to_string()))?,
            currency(&to_currency)
                .map_err(|error| Status::failed_precondition(error.to_string()))?,
        )
        .await
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
        fx_rates.push(HydratedFxRate {
            from_currency,
            to_currency,
            source,
            requested_as_of_date: as_of_date
                .map(|date| date.to_string())
                .unwrap_or_default(),
            rate: rate.rate.to_string(),
            effective_date: rate.effective_date.to_string(),
            rate_set_id: rate.rate_set_id,
            revision: rate.revision,
            base_currency: rate.base_currency.iso_alpha_code.to_string(),
        });
    }
    transaction
        .commit()
        .await
        .map_err(|error| Status::internal(format!("Failed to finish hydration: {}", error)))?;
    Ok(HydrateScriptDependenciesResponse {
        columns,
        aggregates,
        fx_rates,
    })
}

async fn hydrate_column_values(
    transaction: &mut Transaction<'_, Postgres>,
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
            .fetch_optional(&mut **transaction)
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

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
