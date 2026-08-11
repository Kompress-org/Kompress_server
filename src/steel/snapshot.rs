use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::script_support::naming::ScriptNaming;
use crate::column_types::temporal::{TemporalType, read_temporal_text};
use crate::table_script::dependencies::{
    RelationshipHop, ScriptDependencyContext,
};

use super::builtins::functions::{ScriptValue, SteelContext};
use super::builtins::money::{money_from_decimal, parse_decimal_exact};

const PROHIBITED_REFERENCE_TYPES: &[&str] = &["BIGINT"];

pub async fn prepare_script_context(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &HashMap<String, String>,
    value_overrides: &HashMap<(String, i64, String), String>,
) -> Result<SteelContext, Status> {
    let target = sqlx::query_as::<_, (String, Option<String>, i64, i64)>(
        r#"SELECT script.target_column_type, target_column.currency,
                  owner.id, owner.schema_id
           FROM table_scripts script
           JOIN table_definitions owner ON owner.id = script.table_definitions_id
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = owner.id
            AND target_column.physical_name = script.target_column
           WHERE script.id = $1"#,
    )
    .bind(script_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load script target: {}", error)))?;
    let target_money_currency =
        if target.0.eq_ignore_ascii_case("money") {
            Some(target.1.ok_or_else(|| {
                Status::failed_precondition("Money script target has no currency")
            })?)
        } else {
            None
        };
    // The row snapshot came from outside and is keyed by alias, while every
    // stored reference is a real column name. This names them for each other.
    let naming = ScriptNaming::load(tx, target.3, target.2).await?;

    let dependencies = sqlx::query(
        r#"SELECT target.id AS target_table_id, target.table_name,
                  target_schema.name AS target_schema_name, target.is_global,
                  dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name,
                  column_meta.field_type, column_meta.currency,
                  link_column.display_name AS link_column,
                  dependency.link_column_id
           FROM script_dependencies dependency
           JOIN table_definitions target ON target.id = dependency.target_table_id
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           LEFT JOIN table_definition_columns column_meta
             ON column_meta.table_definition_id = target.id
            AND column_meta.physical_name = dependency.context_info->>'column'
           LEFT JOIN table_definition_columns link_column
             ON link_column.id = dependency.link_column_id
           WHERE dependency.script_id = $1"#,
    )
    .bind(script_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load script inputs: {}", error)))?;

    let mut column_values = HashMap::new();
    let mut aggregate_values = HashMap::new();

    for dependency in dependencies {
        let table: String = dependency
            .try_get("table_name")
            .map_err(internal_row_error)?;
        let dependency_type: String = dependency
            .try_get("dependency_type")
            .map_err(internal_row_error)?;
        let dependency_schema: String = dependency
            .try_get("target_schema_name")
            .map_err(internal_row_error)?;
        let dependency_is_global: bool = dependency
            .try_get("is_global")
            .map_err(internal_row_error)?;
        let dependency_table_id: i64 = dependency
            .try_get("target_table_id")
            .map_err(internal_row_error)?;
        let context: serde_json::Value = dependency
            .try_get("context_info")
            .map_err(internal_row_error)?;
        let field_type: Option<String> = dependency
            .try_get("field_type")
            .map_err(internal_row_error)?;
        let currency: Option<String> =
            dependency.try_get("currency").map_err(internal_row_error)?;

        match dependency_type.as_str() {
            "column_access" => {
                let ScriptDependencyContext::ColumnAccess {
                    column,
                    name_in_script,
                } =
                    serde_json::from_value(context).map_err(|error| {
                        crate::error::internal(format!("Invalid column dependency: {}", error))
                    })?
                else {
                    return Err(crate::error::internal("Column dependency has aggregate context"));
                };
                // Every message below names the column the way its owner does.
                let column_alias = naming.column_to_alias(&table, &column)?;
                if field_type
                    .as_deref()
                    .is_some_and(is_prohibited_reference_type)
                {
                    return Err(Status::failed_precondition(format!(
                        "Script input '{}.{}' has a prohibited type",
                        table, column_alias
                    )));
                }

                let value = if table == current_table {
                    // The row snapshot is the caller's, so it is keyed by alias.
                    let value = row_data.get(&column_alias).ok_or_else(|| {
                        Status::failed_precondition(format!(
                            "Declared script input '{}.{}' is missing from the row snapshot",
                            table, column_alias
                        ))
                    })?;
                    script_value(value, field_type.as_deref(), currency.as_deref())?
                } else {
                    // The link this dependency travels was resolved when the
                    // script was saved; its column is the one holding the
                    // referenced row's id.
                    let foreign_key: String = dependency
                        .try_get::<Option<String>, _>("link_column")
                        .map_err(internal_row_error)?
                        .ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "Declared script input '{}.{}' has no resolved link",
                                table, column_alias
                            ))
                        })?;
                    let row_id = row_data
                        .get(&foreign_key)
                        .ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "Declared script input '{}.{}' requires missing foreign key '{}'",
                                table, column_alias, foreign_key
                            ))
                        })?
                        .parse::<i64>()
                        .map_err(|_| {
                            Status::failed_precondition(format!(
                                "Foreign key '{}' is not a valid row id",
                                foreign_key
                            ))
                        })?;

                    let archived_version = if dependency_is_global {
                        let link_column_id: Option<i64> = dependency
                            .try_get("link_column_id")
                            .map_err(internal_row_error)?;
                        if let (Some(source_row_id), Some(link_column_id)) =
                            (current_row_id, link_column_id)
                        {
                            let linked_version = sqlx::query_scalar::<_, i64>(
                                r#"SELECT target_version
                                   FROM global_table_link_versions
                                   WHERE source_table_definition_id = $1
                                     AND source_row_id = $2
                                     AND link_column_id = $3
                                     AND target_row_id = $4
                                   ORDER BY source_version DESC LIMIT 1"#,
                            ).bind(target.2).bind(source_row_id).bind(link_column_id).bind(row_id)
                              .fetch_optional(&mut **tx).await
                              .map_err(|error| crate::error::internal(format!(
                                  "Failed to load linked global version: {error}"
                              )))?;
                            if let Some(version) = linked_version {
                                let current = sqlx::query_scalar::<_, i64>(
                                    "SELECT current_version FROM global_table_current_versions \
                                     WHERE table_definition_id = $1 AND row_id = $2",
                                ).bind(dependency_table_id).bind(row_id)
                                  .fetch_optional(&mut **tx).await
                                  .map_err(|error| crate::error::internal(format!(
                                      "Failed to load current global version: {error}"
                                  )))?;
                                (current != Some(version)).then_some(version)
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    if let Some(value) =
                        value_overrides.get(&(table.clone(), row_id, column.clone()))
                    {
                        script_value(value, field_type.as_deref(), currency.as_deref())?
                    } else {
                        let physical_column: Option<String> = dependency
                            .try_get("physical_name")
                            .map_err(internal_row_error)?;
                        let physical_column = physical_column.ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "Declared script input '{}.{}' no longer exists",
                                table, column_alias
                            ))
                        })?;
                        ensure_identifier(&dependency_schema, "schema")?;
                        ensure_identifier(&table, "table")?;
                        ensure_identifier(&physical_column, "physical column")?;
                        if field_type
                            .as_deref()
                            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
                        {
                            let currency = currency.as_deref().ok_or_else(|| {
                                Status::failed_precondition("Money script input has no currency")
                            })?;
                            let (sql, stored_id, archived) = dependency_column_sql(
                                &dependency_schema, &table, &physical_column,
                                row_id, archived_version, false, false,
                            )?;
                            let mut query = sqlx::query_scalar::<_, Option<Decimal>>(sqlx::AssertSqlSafe(sql))
                                    .bind(stored_id);
                            if archived { query = query.bind(dependency_table_id).bind(archived_version.unwrap()); }
                            let amount = query
                                    .fetch_optional(&mut **tx)
                                    .await
                                    .map_err(|error| {
                                        crate::error::internal(format!(
                                            "Failed to load declared script input '{}.{}': {}",
                                            table, column, error
                                        ))
                                    })?
                                    .ok_or_else(|| {
                                        Status::failed_precondition(format!(
                                            "Required row '{}.{}' is deleted or does not exist",
                                            table, row_id
                                        ))
                                    })?;
                            match amount {
                                Some(amount) => ScriptValue::Money(
                                    money_from_decimal(amount, currency)
                                        .map_err(Status::failed_precondition)?,
                                ),
                                None => ScriptValue::Plain(String::new()),
                            }
                        } else if let Some(temporal_type) = field_type
                            .as_deref()
                            .and_then(|field_type| TemporalType::parse(field_type).ok())
                        {
                            let (sql, stored_id, archived) = dependency_column_sql(
                                &dependency_schema, &table, &physical_column,
                                row_id, archived_version, false, true,
                            )?;
                            let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(stored_id);
                            if archived { query = query.bind(dependency_table_id).bind(archived_version.unwrap()); }
                            let row = query
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(|error| {
                                    crate::error::internal(format!(
                                        "Failed to load declared temporal script input '{}.{}': {}",
                                        table, column, error
                                    ))
                                })?
                                .ok_or_else(|| {
                                    Status::failed_precondition(format!(
                                        "Required row '{}.{}' is deleted or does not exist",
                                        table, row_id
                                    ))
                                })?;
                            ScriptValue::Plain(read_temporal_text(&row, "value", temporal_type)?)
                        } else {
                            let (sql, stored_id, archived) = dependency_column_sql(
                                &dependency_schema, &table, &physical_column,
                                row_id, archived_version, true, false,
                            )?;
                            let mut query = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                                .bind(stored_id);
                            if archived { query = query.bind(dependency_table_id).bind(archived_version.unwrap()); }
                            let value = query
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(|error| {
                                    crate::error::internal(format!(
                                        "Failed to load declared script input '{}.{}': {}",
                                        table, column, error
                                    ))
                                })?
                                .ok_or_else(|| {
                                    Status::failed_precondition(format!(
                                        "Required row '{}.{}' is deleted or does not exist",
                                        table, row_id
                                    ))
                                })?;
                            script_value(&value, field_type.as_deref(), currency.as_deref())?
                        }
                    }
                };

                // The Steel runtime asks for its inputs by the text the script
                // wrote, so that text -- not the table it resolves to -- keys
                // the context.
                column_values.insert((name_in_script, column), value);
            }
            "related_aggregate" => {
                let ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    path,
                } = serde_json::from_value(context).map_err(|error| {
                    crate::error::internal(format!("Invalid aggregate dependency: {}", error))
                })?
                else {
                    return Err(crate::error::internal("Aggregate dependency has column context"));
                };
                let value = prepare_aggregate_value(
                    tx,
                    schema_name,
                    current_table,
                    current_row_id,
                    row_data,
                    &table,
                    &operation,
                    column.as_deref(),
                    &path,
                    field_type.as_deref(),
                    currency.as_deref(),
                )
                .await?;
                aggregate_values.insert(
                    (operation, table, column.unwrap_or_default(), via_table),
                    value,
                );
            }
            "quantity_effect" => {}
            other => {
                return Err(crate::error::internal(format!(
                    "Unsupported script dependency type '{}'",
                    other
                )));
            }
        }
    }

    Ok(SteelContext::new(
        column_values,
        aggregate_values,
        row_data.keys().cloned().collect::<HashSet<_>>(),
        target_money_currency,
    ))
}

fn dependency_column_sql(
    schema: &str,
    table: &str,
    column: &str,
    row_id: i64,
    archived_version: Option<i64>,
    text_output: bool,
    value_alias: bool,
) -> Result<(String, i64, bool), Status> {
    ensure_identifier(schema, "schema")?;
    ensure_identifier(table, "table")?;
    ensure_identifier(column, "physical column")?;
    let archived = archived_version.is_some();
    let stored_id = row_id;
    let qualifier = if archived { "restored." } else { "" };
    let expression = if text_output {
        format!("COALESCE({qualifier}\"{column}\"::TEXT, '')")
    } else {
        format!("{qualifier}\"{column}\"")
    };
    let expression = if value_alias {
        format!("{expression} AS value")
    } else {
        expression
    };
    let sql = if archived {
        format!(
            "SELECT {expression} FROM global_table_row_archives archive_row \
             CROSS JOIN LATERAL jsonb_populate_record(\
                 NULL::\"{schema}\".\"{table}\", archive_row.snapshot\
             ) restored \
             WHERE archive_row.source_row_id = $1 AND archive_row.table_definition_id = $2
               AND archive_row.version_number = $3"
        )
    } else {
        format!(
            "SELECT {expression} FROM \"{schema}\".\"{table}\" \
             WHERE id = $1 AND deleted = FALSE"
        )
    };
    Ok((sql, stored_id, archived))
}

/// The alias a link column currently carries, for the one place a stored path
/// has to meet data that came from outside keyed by alias.
async fn link_column_alias(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    table_name: &str,
    physical_name: &str,
) -> Result<String, Status> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT column_meta.display_name
           FROM table_definition_columns column_meta
           JOIN table_definitions table_meta
             ON table_meta.id = column_meta.table_definition_id
           JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
           WHERE schema_meta.name = $1
             AND table_meta.table_name = $2
             AND column_meta.physical_name = $3"#,
    )
    .bind(schema_name)
    .bind(table_name)
    .bind(physical_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        // Naming the column here is what this lookup failed to do, so the
        // physical name is the operator's to see and not the caller's.
        tracing::error!(
            %error,
            table = %table_name,
            column = %physical_name,
            "Link column has no alias"
        );
        Status::failed_precondition(format!(
            "A link on table '{table_name}' that this aggregate travels has no public alias"
        ))
    })
}

async fn prepare_aggregate_value(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &HashMap<String, String>,
    target_table: &str,
    operation: &str,
    column: Option<&str>,
    path: &[RelationshipHop],
    field_type: Option<&str>,
    currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    let physical_column = match (operation, column) {
        ("count_rows" | "exists", None) => None,
        (_, Some(column)) => {
            let physical = sqlx::query_scalar::<_, String>(
                r#"SELECT column_meta.physical_name
                   FROM table_definition_columns column_meta
                   JOIN table_definitions table_meta
                     ON table_meta.id = column_meta.table_definition_id
                   JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
                   WHERE schema_meta.name = $1
                     AND table_meta.table_name = $2
                     AND column_meta.physical_name = $3"#,
            )
            .bind(schema_name)
            .bind(target_table)
            .bind(column)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                Status::failed_precondition(format!(
                    "Failed to resolve aggregate input '{}.{}': {}",
                    target_table, column, error
                ))
            })?;
            Some(physical)
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "Aggregate '{}' has invalid column arguments",
                operation
            )));
        }
    };

    aggregate_dependency_value(
        tx,
        schema_name,
        current_table,
        current_row_id,
        row_data,
        target_table,
        operation,
        column,
        path,
        field_type,
        currency,
        physical_column.as_deref(),
    )
    .await
}

pub(crate) async fn aggregate_dependency_value(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &HashMap<String, String>,
    target_table: &str,
    operation: &str,
    column: Option<&str>,
    path: &[RelationshipHop],
    field_type: Option<&str>,
    currency: Option<&str>,
    physical_column: Option<&str>,
) -> Result<ScriptValue, Status> {
    let is_money_aggregate = field_type
        .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
        && matches!(operation, "sum" | "min" | "max");
    let temporal_aggregate = field_type
        .and_then(|field_type| TemporalType::parse(field_type).ok())
        .filter(|_| matches!(operation, "min" | "max"));
    let expression = match (operation, column, physical_column) {
        ("count_rows" | "exists", None, None) => "COUNT(*)::TEXT",
        ("sum", Some(_), Some(_)) if is_money_aggregate => "COALESCE(SUM(value), 0)",
        ("min", Some(_), Some(_)) if is_money_aggregate => "MIN(value)",
        ("max", Some(_), Some(_)) if is_money_aggregate => "MAX(value)",
        ("min", Some(_), Some(_)) if temporal_aggregate.is_some() => "MIN(value)",
        ("max", Some(_), Some(_)) if temporal_aggregate.is_some() => "MAX(value)",
        ("sum", Some(_), Some(_)) => "SUM(value)::TEXT",
        ("min", Some(_), Some(_)) => "MIN(value)::TEXT",
        ("max", Some(_), Some(_)) => "MAX(value)::TEXT",
        ("count", Some(_), Some(_)) => "COUNT(value)::TEXT",
        ("count_distinct", Some(_), Some(_)) => "COUNT(DISTINCT value)::TEXT",
        ("any", Some(_), Some(_)) => "BOOL_OR(value)::TEXT",
        ("all", Some(_), Some(_)) => "BOOL_AND(value)::TEXT",
        ("count_rows" | "exists", _, _) => {
            return Err(Status::invalid_argument(format!(
                "Aggregate '{}' does not accept a column",
                operation
            )));
        }
        (_, Some(_), None) => {
            return Err(Status::failed_precondition(format!(
                "Aggregate input '{}.{}' has no physical column mapping",
                target_table,
                column.unwrap_or_default()
            )));
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "Unsupported related aggregate operation '{}'",
                operation
            )));
        }
    };

    if path
        .last()
        .map(|hop| hop.to_table.as_str())
        .unwrap_or(current_table)
        != target_table
    {
        return Err(crate::error::internal(
            "Stored aggregate path ends at the wrong table",
        ));
    }

    let money_currency = if is_money_aggregate {
        let currency_code = currency.ok_or_else(|| {
            Status::failed_precondition(format!(
                "Money aggregate input '{}.{}' has no currency",
                target_table,
                column.unwrap_or_default()
            ))
        })?;
        money_from_decimal(Decimal::ZERO, currency_code).map_err(Status::failed_precondition)?;
        Some(currency_code)
    } else {
        None
    };

    let (start_row_id, start_table, query_path) = if let Some(row_id) = current_row_id {
        (row_id, current_table, path)
    } else {
        let Some(first) = path.first() else {
            return pending_current_row_aggregate_value(
                operation,
                column,
                row_data,
                money_currency,
            );
        };
        if first.fk_source_table != first.from_table {
            return empty_aggregate_value(operation, money_currency);
        }
        // The path holds real column names; the row snapshot came from outside
        // and is keyed by alias, so the link is named back before the lookup.
        let alias =
            link_column_alias(tx, schema_name, &first.from_table, &first.fk_column).await?;
        let Some(row_id) = row_data.get(&alias).filter(|value| !value.is_empty()) else {
            return empty_aggregate_value(operation, money_currency);
        };
        let row_id = row_id.parse::<i64>().map_err(|_| {
            Status::failed_precondition(format!("Foreign key '{}' is not a valid row id", alias))
        })?;
        (row_id, first.to_table.as_str(), &path[1..])
    };

    let reachable = reachable_rows_sql(
        schema_name,
        start_table,
        target_table,
        query_path,
        physical_column.as_deref(),
    )?;

    let sql = format!(
        "SELECT {} AS value FROM ({}) reachable",
        expression, reachable
    );
    if let Some(currency_code) = money_currency {
        let amount = sqlx::query_scalar::<_, Option<Decimal>>(sqlx::AssertSqlSafe(sql))
            .bind(start_row_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Related aggregate failed: {}", error)))?;
        return match amount {
            Some(amount) => money_from_decimal(amount, currency_code)
                .map(ScriptValue::Money)
                .map_err(Status::failed_precondition),
            None => Ok(ScriptValue::Plain(String::new())),
        };
    }
    if let Some(temporal_type) = temporal_aggregate {
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(start_row_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Related aggregate failed: {}", error)))?;
        return Ok(ScriptValue::Plain(read_temporal_text(
            &row,
            "value",
            temporal_type,
        )?));
    }

    let raw_value = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
        .bind(start_row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Related aggregate failed: {}", error)))?;

    match operation {
        "exists" => Ok(ScriptValue::Plain(
            (raw_value.as_deref().unwrap_or("0") != "0").to_string(),
        )),
        "sum" | "min" | "max" | "any" | "all" => {
            Ok(ScriptValue::Plain(raw_value.unwrap_or_default()))
        }
        _ => raw_value.map(ScriptValue::Plain).ok_or_else(|| {
            crate::error::internal(format!(
                "Aggregate '{}' returned no value for table '{}'",
                operation, target_table
            ))
        }),
    }
}

fn pending_current_row_aggregate_value(
    operation: &str,
    column: Option<&str>,
    row_data: &HashMap<String, String>,
    money_currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    if operation == "count_rows" {
        return Ok(ScriptValue::Plain("1".to_string()));
    }
    if operation == "exists" {
        return Ok(ScriptValue::Plain("true".to_string()));
    }

    let value = column
        .and_then(|column| row_data.get(column))
        .filter(|value| !value.is_empty())
        .map(String::as_str);
    match (operation, money_currency) {
        ("count" | "count_distinct", _) => Ok(ScriptValue::Plain(
            if value.is_some() { "1" } else { "0" }.to_string(),
        )),
        ("sum", Some(currency_code)) => money_aggregate_value(value.unwrap_or("0"), currency_code),
        ("min" | "max", Some(currency_code)) => match value {
            Some(value) => money_aggregate_value(value, currency_code),
            None => Ok(ScriptValue::Plain(String::new())),
        },
        ("sum" | "min" | "max" | "any" | "all", _) => {
            Ok(ScriptValue::Plain(value.unwrap_or_default().to_string()))
        }
        (operation, _) => Err(Status::invalid_argument(format!(
            "Unsupported related aggregate operation '{}'",
            operation
        ))),
    }
}

fn empty_aggregate_value(
    operation: &str,
    money_currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    match (operation, money_currency) {
        ("count" | "count_distinct" | "count_rows", _) => Ok(ScriptValue::Plain("0".to_string())),
        ("exists", _) => Ok(ScriptValue::Plain("false".to_string())),
        ("sum", Some(currency_code)) => money_aggregate_value("0", currency_code),
        ("sum" | "min" | "max" | "any" | "all", _) => Ok(ScriptValue::Plain(String::new())),
        (operation, _) => Err(Status::invalid_argument(format!(
            "Unsupported related aggregate operation '{}'",
            operation
        ))),
    }
}

fn money_aggregate_value(value: &str, currency_code: &str) -> Result<ScriptValue, Status> {
    let amount = parse_decimal_exact(value).map_err(|_| {
        Status::failed_precondition(format!("Invalid stored money amount: {}", value))
    })?;
    money_from_decimal(amount, currency_code)
        .map(ScriptValue::Money)
        .map_err(Status::failed_precondition)
}

fn reachable_rows_sql(
    schema_name: &str,
    start_table: &str,
    target_table: &str,
    path: &[RelationshipHop],
    physical_column: Option<&str>,
) -> Result<String, Status> {
    ensure_identifier(schema_name, "schema")?;
    ensure_identifier(start_table, "table")?;
    ensure_identifier(target_table, "table")?;
    if let Some(column) = physical_column {
        ensure_identifier(column, "physical column")?;
    }
    for hop in path {
        ensure_identifier(&hop.to_table, "relationship table")?;
        ensure_identifier(&hop.fk_column, "relationship foreign key")?;
    }

    let mut sql = format!(
        "SELECT DISTINCT t{}.id{} FROM \"{}\".\"{}\" t0",
        path.len(),
        physical_column
            .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
            .unwrap_or_default(),
        schema_name,
        start_table
    );
    for (index, hop) in path.iter().enumerate() {
        let condition = if hop.fk_source_table == hop.from_table {
            format!("t{}.id = t{}.\"{}\"", index + 1, index, hop.fk_column)
        } else {
            format!("t{}.\"{}\" = t{}.id", index + 1, hop.fk_column, index)
        };
        sql.push_str(&format!(
            " JOIN \"{}\".\"{}\" t{} ON {} AND t{}.deleted = FALSE",
            schema_name,
            hop.to_table,
            index + 1,
            condition,
            index + 1
        ));
    }
    sql.push_str(" WHERE t0.id = $1 AND t0.deleted = FALSE");
    if path
        .last()
        .map(|hop| hop.to_table.as_str())
        .unwrap_or(start_table)
        != target_table
    {
        return Err(crate::error::internal(
            "Stored aggregate path ends at the wrong table",
        ));
    }
    Ok(sql)
}

fn script_value(
    value: &str,
    field_type: Option<&str>,
    currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    if field_type.is_some_and(|field_type| field_type.eq_ignore_ascii_case("money")) {
        let currency = currency
            .ok_or_else(|| Status::failed_precondition("Money script input has no currency"))?;
        let amount = parse_decimal_exact(value).map_err(|_| {
            Status::failed_precondition(format!("Invalid stored money amount: {}", value))
        })?;
        return money_from_decimal(amount, currency)
            .map(ScriptValue::Money)
            .map_err(Status::failed_precondition);
    }

    let value = match field_type.map(normalize_data_type).as_deref() {
        Some("BOOLEAN" | "BOOL") => match value.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
            "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
            _ => value.to_string(),
        },
        _ => value.to_string(),
    };
    Ok(ScriptValue::Plain(value))
}

fn is_prohibited_reference_type(field_type: &str) -> bool {
    let normalized = normalize_data_type(field_type);
    PROHIBITED_REFERENCE_TYPES
        .iter()
        .any(|prohibited| normalized.starts_with(prohibited))
}

fn normalize_data_type(field_type: &str) -> String {
    field_type
        .to_ascii_uppercase()
        .split('(')
        .next()
        .unwrap_or(field_type)
        .trim()
        .to_string()
}

fn ensure_identifier(identifier: &str, kind: &str) -> Result<(), Status> {
    let valid = !identifier.is_empty()
        && identifier.len() <= 63
        && identifier
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_');
    if valid {
        Ok(())
    } else {
        Err(Status::failed_precondition(format!(
            "Stored {} '{}' is not a safe SQL identifier",
            kind, identifier
        )))
    }
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read script dependency: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_reachability_uses_physical_columns_and_filters_deleted_rows() {
        let path = vec![RelationshipHop {
            from_table: "invoice".to_string(),
            to_table: "item".to_string(),
            fk_source_table: "item".to_string(),
            fk_column: "4".to_string(),
        }];

        let sql = reachable_rows_sql("finance", "invoice", "item", &path, Some("column_2"))
            .expect("valid relationship path should produce SQL");

        assert!(sql.contains("\"finance\".\"invoice\" t0"));
        assert!(sql.contains("t1.\"column_2\" AS value"));
        assert!(sql.contains("t1.deleted = FALSE"));
        assert!(sql.contains("t0.deleted = FALSE"));
        assert!(sql.contains("t1.\"4\" = t0.id"));
    }

    #[test]
    fn temporal_columns_are_available_to_script_snapshots() {
        assert!(!is_prohibited_reference_type("instant(6)"));
        assert!(!is_prohibited_reference_type("user_datetime"));
        assert!(!is_prohibited_reference_type("raw_datetime(3)"));
        assert!(!is_prohibited_reference_type("date"));
        assert!(!is_prohibited_reference_type("time(6)"));
        assert!(!is_prohibited_reference_type("duration(6)"));
        assert!(!is_prohibited_reference_type("period"));
        assert!(is_prohibited_reference_type("bigint"));
    }

    #[test]
    fn aggregate_reachability_rejects_a_path_ending_at_another_table() {
        let path = vec![RelationshipHop {
            from_table: "invoice".to_string(),
            to_table: "item".to_string(),
            fk_source_table: "item".to_string(),
            fk_column: "4".to_string(),
        }];

        let error = reachable_rows_sql("finance", "invoice", "payment", &path, None)
            .expect_err("wrong terminal table must be rejected");

        assert_eq!(
            error.message(),
            "Stored aggregate path ends at the wrong table"
        );
    }

    #[test]
    fn pending_current_row_aggregates_use_the_unsaved_row() {
        let row_data = HashMap::from([("amount".to_string(), "12.50".to_string())]);

        let ScriptValue::Plain(sum) =
            pending_current_row_aggregate_value("sum", Some("amount"), &row_data, None)
                .expect("pending sum should use the current value")
        else {
            panic!("plain pending sum expected");
        };
        let ScriptValue::Plain(count_rows) =
            pending_current_row_aggregate_value("count_rows", None, &row_data, None)
                .expect("pending row should count itself")
        else {
            panic!("plain row count expected");
        };

        assert_eq!(sum, "12.50");
        assert_eq!(count_rows, "1");
    }

    #[test]
    fn pending_unreachable_relationship_uses_empty_set_aggregates() {
        let ScriptValue::Plain(count_rows) = empty_aggregate_value("count_rows", None)
            .expect("an unreachable pending relationship should contain no rows")
        else {
            panic!("plain row count expected");
        };
        let ScriptValue::Plain(exists) = empty_aggregate_value("exists", None)
            .expect("an unreachable pending relationship should not exist")
        else {
            panic!("plain existence value expected");
        };
        let ScriptValue::Money(sum) = empty_aggregate_value("sum", Some("EUR"))
            .expect("an empty money aggregate should have a typed zero sum")
        else {
            panic!("money sum expected");
        };

        assert_eq!(count_rows, "0");
        assert_eq!(exists, "false");
        assert_eq!(*sum.amount(), Decimal::ZERO);
        assert_eq!(sum.currency().iso_alpha_code, "EUR");
    }
}
