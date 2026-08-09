use crate::steel::server::{ScriptValue, aggregate_dependency_value};
use crate::table_script::handlers::dependency_analyzer::{
    RelationshipHop, ScriptDependencyContext,
};
use common::proto::komp_ac::table_script::{
    HydrateScriptDependenciesRequest, HydrateScriptDependenciesResponse, HydratedAggregateValue,
    HydratedColumnValue,
};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

use crate::shared::money::money_from_decimal;
use crate::shared::temporal::{TemporalType, read_temporal_text};

struct RequestedAggregate {
    operation: String,
    target_table: String,
    column: Option<String>,
    via_table: String,
    path: Vec<RelationshipHop>,
    physical_name: Option<String>,
    field_type: Option<String>,
    currency: Option<String>,
}

struct RequestedColumnDependency {
    target_table: String,
    /// The link travelled to reach the target row, resolved when the script was
    /// saved. This is the field of the current row holding that row's id.
    link_column: String,
    column: String,
    physical_name: String,
    field_type: String,
    currency: Option<String>,
}

pub async fn hydrate_script_dependencies(
    db_pool: &PgPool,
    request: HydrateScriptDependenciesRequest,
) -> Result<HydrateScriptDependenciesResponse, Status> {
    let mut transaction = db_pool
        .begin()
        .await
        .map_err(|error| crate::shared::error::internal(format!("Failed to start hydration: {}", error)))?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *transaction)
        .await
        .map_err(|error| {
            crate::shared::error::internal(format!("Failed to configure hydration snapshot: {}", error))
        })?;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&request.profile_name)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| crate::shared::error::internal(format!("Profile lookup failed: {}", error)))?
        .ok_or_else(|| Status::not_found("Profile not found"))?;
    let owner_exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE)",
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_one(&mut *transaction)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Table lookup failed: {}", error)))?;
    if !owner_exists {
        return Err(Status::not_found("Table not found"));
    }

    let dependency_rows = sqlx::query(
        r#"SELECT target.table_name AS target_table, dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name,
                  column_meta.field_type, column_meta.currency,
                  column_meta.display_name AS column_alias,
                  link_column.display_name AS link_column
           FROM table_scripts script
           JOIN script_dependencies dependency ON dependency.script_id = script.id
           JOIN table_definitions target ON target.id = dependency.target_table_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE script.schema_id = $1
             AND script.target_table = $2
             AND dependency.dependency_type IN ('column_access', 'related_aggregate')
           ORDER BY dependency.id"#,
    )
    .bind(schema_id)
    .bind(&request.table_name)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| crate::shared::error::internal(format!("Failed to load dependencies: {}", error)))?;
    let mut requested_columns = Vec::new();
    let mut requested_aggregates = Vec::new();
    let mut seen_columns = HashSet::new();
    let mut seen_aggregates = HashSet::new();
    for row in dependency_rows {
        let target_table: String = row
            .try_get("target_table")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency row: {}", error)))?;
        let context: serde_json::Value = row
            .try_get("context_info")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency context: {}", error)))?;
        let dependency_type: String = row
            .try_get("dependency_type")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency type: {}", error)))?;
        let physical_name: Option<String> = row
            .try_get("physical_name")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency column: {}", error)))?;
        let field_type: Option<String> = row.try_get("field_type").map_err(|error| {
            crate::shared::error::internal(format!("Invalid aggregate field type: {}", error))
        })?;
        let currency: Option<String> = row
            .try_get("currency")
            .map_err(|error| crate::shared::error::internal(format!("Invalid aggregate currency: {}", error)))?;
        // Everything below this point is on its way to the client, which has
        // only ever heard the alias.
        let column_alias: Option<String> = row
            .try_get("column_alias")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency column: {}", error)))?;
        let link_column: Option<String> = row
            .try_get("link_column")
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency link: {}", error)))?;
        let context: ScriptDependencyContext = serde_json::from_value(context)
            .map_err(|error| crate::shared::error::internal(format!("Invalid dependency context: {}", error)))?;
        match (dependency_type.as_str(), context) {
            ("column_access", ScriptDependencyContext::ColumnAccess { column: _, .. })
                if target_table != request.table_name =>
            {
                let column = column_alias.clone().ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "A stored script column in table '{}' has no public alias mapping",
                        target_table
                    ))
                })?;
                // Two links to one table read the same column through
                // different rows, so the link is part of the identity.
                let link_column = link_column.ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "Script dependency '{}.{}' has no resolved link",
                        target_table, column
                    ))
                })?;
                if seen_columns.insert((link_column.clone(), column.clone())) {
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
                        link_column,
                        column,
                        physical_name,
                        field_type,
                        currency,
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
                let column = match column {
                    Some(_) => Some(column_alias.clone().ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "A stored aggregate column in table '{}' has no public alias mapping",
                            target_table
                        ))
                    })?),
                    None => None,
                };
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
                        currency,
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
            aggregate.currency.as_deref(),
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
            currency: aggregate.currency.unwrap_or_default(),
        });
    }
    transaction
        .commit()
        .await
        .map_err(|error| crate::shared::error::internal(format!("Failed to finish hydration: {}", error)))?;
    Ok(HydrateScriptDependenciesResponse {
        columns,
        aggregates,
    })
}

async fn hydrate_column_values(
    transaction: &mut Transaction<'_, Postgres>,
    request: &HydrateScriptDependenciesRequest,
    requested: Vec<RequestedColumnDependency>,
) -> Result<Vec<HydratedColumnValue>, Status> {
    let mut grouped = HashMap::<(String, i64), Vec<RequestedColumnDependency>>::new();
    for column in requested {
        let foreign_key = column.link_column.clone();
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
                if column.field_type.eq_ignore_ascii_case("money")
                    || TemporalType::parse(&column.field_type).is_ok()
                {
                    format!(
                        "{} AS {}",
                        quote_identifier(&column.physical_name),
                        quote_identifier(&format!("value_{}", index))
                    )
                } else {
                    format!(
                        "COALESCE({}::TEXT, '') AS {}",
                        quote_identifier(&column.physical_name),
                        quote_identifier(&format!("value_{}", index))
                    )
                }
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
                crate::shared::error::internal(format!(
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
            let value_name = format!("value_{}", index);
            let value = if column.field_type.eq_ignore_ascii_case("money") {
                let currency = column.currency.as_deref().ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "Money dependency '{}.{}' has no base currency",
                        column.target_table, column.column
                    ))
                })?;
                row.try_get::<Option<Decimal>, _>(value_name.as_str())
                    .map_err(|error| {
                        crate::shared::error::internal(format!("Invalid hydrated money value: {}", error))
                    })?
                    .map(|amount| {
                        money_from_decimal(amount, currency)
                            .map(|money| money.amount().to_string())
                            .map_err(Status::failed_precondition)
                    })
                    .transpose()?
                    .unwrap_or_default()
            } else if let Ok(temporal_type) = TemporalType::parse(&column.field_type) {
                read_temporal_text(&row, value_name.as_str(), temporal_type)?
            } else {
                row.try_get::<String, _>(value_name.as_str())
                    .map_err(|error| {
                        crate::shared::error::internal(format!("Invalid hydrated value: {}", error))
                    })?
            };
            hydrated.push(HydratedColumnValue {
                target_table: column.target_table,
                row_id,
                column: column.column,
                value,
                field_type: column.field_type,
                currency: column.currency.unwrap_or_default(),
            });
        }
    }
    Ok(hydrated)
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
