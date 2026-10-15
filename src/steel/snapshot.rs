use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_script::dependencies::{AggregateOperation, DependencyKind};
use common::money::MoneyRounding;
use std::collections::{HashMap, HashSet};

use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::stored_money::read_optional_money;
use crate::column_types::temporal::{InstantText, TemporalType, read_temporal_text};
use crate::table_script::dependencies::{RelationshipHop, ScriptDependencyContext};

use super::builtins::functions::{ScriptValue, SteelContext};
use super::builtins::money::{money_from_decimal, parse_decimal_exact};

const PROHIBITED_REFERENCE_TYPES: &[&str] = &["BIGINT"];

#[derive(sqlx::FromRow)]
struct ScriptTargetMetadata {
    target_column_type: String,
    currency: Option<String>,
    #[sqlx(try_from = "String")]
    rounding: MoneyRounding,
    physical_name: String,
}

pub async fn prepare_script_context(
    tx: &mut Transaction<'_, Postgres>,
    script_id: i64,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<String>,
    value_overrides: &HashMap<(String, i64, String), String>,
    row_money_currencies: &HashMap<String, String>,
) -> Result<SteelContext, Status> {
    let target = sqlx::query_as::<_, ScriptTargetMetadata>(
        r#"SELECT script.target_column_type, target_column.currency,
                  target_column.rounding, target_column.physical_name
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
    let target_money_currency = if target.target_column_type.eq_ignore_ascii_case("money") {
        Some(target.currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-d733797fcba2")
        })?)
    } else if crate::capabilities::registry().decimal_type(&target.target_column_type) {
        Some(
            row_money_currencies
                .get(&target.physical_name)
                .cloned()
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-5057e3fd804c")
                })?,
        )
    } else {
        None
    };

    let dependencies = sqlx::query(
        r#"SELECT target.table_name,
                  target_schema.name AS target_schema_name,
                  dependency.dependency_type,
                  dependency.context_info, column_meta.physical_name,
                  column_meta.field_type, column_meta.currency,
                  link_column.physical_name AS link_column,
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
        let dependency_type: DependencyKind = dependency
            .try_get("dependency_type")
            .map_err(internal_row_error)?;
        let dependency_schema: String = dependency
            .try_get("target_schema_name")
            .map_err(internal_row_error)?;
        let context: serde_json::Value = dependency
            .try_get("context_info")
            .map_err(internal_row_error)?;
        let field_type: Option<String> = dependency
            .try_get("field_type")
            .map_err(internal_row_error)?;
        let currency: Option<String> =
            dependency.try_get("currency").map_err(internal_row_error)?;

        match dependency_type {
            DependencyKind::ColumnAccess => {
                let ScriptDependencyContext::ColumnAccess {
                    column,
                    name_in_script,
                } = serde_json::from_value(context).map_err(|error| {
                    crate::error::internal(format!("Invalid column dependency: {}", error))
                })?
                else {
                    return Err(crate::error::internal(
                        "Column dependency has aggregate context",
                    ));
                };
                if field_type
                    .as_deref()
                    .is_some_and(is_prohibited_reference_type)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-5ef2ce6b4757",
                        &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                    ));
                }

                let value = if table == current_table {
                    let value = row_data.get(&column).ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-4eb7e03d54d1",
                            &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                        )
                    })?;
                    if let Some(currency) = row_money_currencies.get(&column) {
                        script_value(value, Some("money"), Some(currency))?
                    } else {
                        script_value(value, field_type.as_deref(), currency.as_deref())?
                    }
                } else {
                    // The link this dependency travels was resolved when the
                    // script was saved; its column is the one holding the
                    // referenced row's id.
                    let foreign_key: String = dependency
                        .try_get::<Option<String>, _>("link_column")
                        .map_err(internal_row_error)?
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-1ea2c6455e29",
                                &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                            )
                        })?;
                    let row_id = row_data
                        .get(&foreign_key)
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-d593ab9f207b",
                                &[
                                    ("v0", format!("{}", table)),
                                    ("v1", format!("{}", column)),
                                    ("v2", format!("{}", foreign_key)),
                                ],
                            )
                        })?
                        .parse::<i64>()
                        .map_err(|_| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-7c907eacb149",
                                &[("v0", format!("{}", foreign_key))],
                            )
                        })?;

                    if let Some(value) =
                        value_overrides.get(&(table.clone(), row_id, column.clone()))
                    {
                        script_value(value, field_type.as_deref(), currency.as_deref())?
                    } else {
                        let physical_column: Option<String> = dependency
                            .try_get("physical_name")
                            .map_err(internal_row_error)?;
                        let physical_column = physical_column.ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-d5e270f228e9",
                                &[("v0", format!("{}", table)), ("v1", format!("{}", column))],
                            )
                        })?;
                        ensure_identifier(&dependency_schema, "schema")?;
                        ensure_table_identifier(&table)?;
                        ensure_identifier(&physical_column, "physical column")?;
                        let source =
                            crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
                                &mut **tx,
                                &dependency_schema,
                                &table,
                            )
                            .await?;
                        if field_type
                            .as_deref()
                            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
                        {
                            let currency = currency.as_deref().ok_or_else(|| {
                                crate::i18n::status(
                                    tonic::Code::FailedPrecondition,
                                    "server-c8717a5eb368",
                                )
                            })?;
                            let sql =
                                dependency_column_sql(&source, &physical_column, false, false)?;
                            let money_row = sqlx::query(sqlx::AssertSqlSafe(sql))
                                .bind(row_id)
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(|error| {
                                    crate::error::internal(format!(
                                        "Failed to load declared script input '{}.{}': {}",
                                        table, column, error
                                    ))
                                })?
                                .ok_or_else(|| {
                                    crate::i18n::status_args(
                                        tonic::Code::FailedPrecondition,
                                        "server-template-8222f13d0e36",
                                        &[
                                            ("v0", format!("{}", table)),
                                            ("v1", format!("{}", row_id)),
                                        ],
                                    )
                                })?;
                            match read_optional_money(&money_row, &physical_column, currency)? {
                                Some(money) => ScriptValue::Money(money),
                                None => ScriptValue::Plain(String::new()),
                            }
                        } else if let Some(temporal_type) = field_type
                            .as_deref()
                            .and_then(|field_type| TemporalType::parse(field_type).ok())
                        {
                            let sql =
                                dependency_column_sql(&source, &physical_column, false, true)?;
                            let row = sqlx::query(sqlx::AssertSqlSafe(sql))
                                .bind(row_id)
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(|error| {
                                    crate::error::internal(format!(
                                        "Failed to load declared temporal script input '{}.{}': {}",
                                        table, column, error
                                    ))
                                })?
                                .ok_or_else(|| {
                                    crate::i18n::status_args(
                                        tonic::Code::FailedPrecondition,
                                        "server-template-8222f13d0e36",
                                        &[
                                            ("v0", format!("{}", table)),
                                            ("v1", format!("{}", row_id)),
                                        ],
                                    )
                                })?;
                            ScriptValue::Plain(read_temporal_text(
                                &row,
                                "value",
                                temporal_type,
                                InstantText::Canonical,
                            )?)
                        } else {
                            let sql =
                                dependency_column_sql(&source, &physical_column, true, false)?;
                            let value = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql))
                                .bind(row_id)
                                .fetch_optional(&mut **tx)
                                .await
                                .map_err(|error| {
                                    crate::error::internal(format!(
                                        "Failed to load declared script input '{}.{}': {}",
                                        table, column, error
                                    ))
                                })?
                                .ok_or_else(|| {
                                    crate::i18n::status_args(
                                        tonic::Code::FailedPrecondition,
                                        "server-template-8222f13d0e36",
                                        &[
                                            ("v0", format!("{}", table)),
                                            ("v1", format!("{}", row_id)),
                                        ],
                                    )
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
            DependencyKind::RelatedAggregate => {
                let ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    via_table,
                    path,
                } = serde_json::from_value(context).map_err(|error| {
                    crate::error::internal(format!("Invalid aggregate dependency: {}", error))
                })?
                else {
                    return Err(crate::error::internal(
                        "Aggregate dependency has column context",
                    ));
                };
                let value = aggregate_dependency_value(
                    tx,
                    schema_name,
                    current_table,
                    current_row_id,
                    row_data,
                    &table,
                    operation,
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
            DependencyKind::LedgerEffect => {}
        }
    }

    Ok(SteelContext::new(
        column_values,
        aggregate_values,
        row_data.keys().cloned().collect::<HashSet<_>>(),
        target_money_currency,
    )
    .with_money_rounding(target.rounding))
}

fn dependency_column_sql(
    source: &str,
    column: &str,
    text_output: bool,
    value_alias: bool,
) -> Result<String, Status> {
    ensure_identifier(column, "physical column")?;
    let expression = if text_output {
        format!("COALESCE(\"{column}\"::TEXT, '')")
    } else {
        format!("\"{column}\"")
    };
    let expression = if value_alias {
        format!("{expression} AS value")
    } else {
        expression
    };
    Ok(format!(
        "SELECT {expression} FROM {source} dependency \
         WHERE id = $1 AND deleted = FALSE"
    ))
}

pub(crate) async fn aggregate_dependency_value(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    current_table: &str,
    current_row_id: Option<i64>,
    row_data: &PhysicalRow<String>,
    target_table: &str,
    operation: AggregateOperation,
    column: Option<&str>,
    path: &[RelationshipHop],
    field_type: Option<&str>,
    currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    if field_type.is_some_and(|field_type| crate::capabilities::registry().decimal_type(field_type))
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-2294aa8bbd2b",
        ));
    }
    let is_money_aggregate = field_type
        .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
        && matches!(
            operation,
            AggregateOperation::Sum | AggregateOperation::Min | AggregateOperation::Max
        );
    let temporal_aggregate = field_type
        .and_then(|field_type| TemporalType::parse(field_type).ok())
        .filter(|_| matches!(operation, AggregateOperation::Min | AggregateOperation::Max));
    let expression = match (operation, column) {
        (AggregateOperation::CountRows | AggregateOperation::Exists, None) => "COUNT(*)::TEXT",
        (AggregateOperation::Sum, Some(_)) if is_money_aggregate => "COALESCE(SUM(value), 0)",
        (AggregateOperation::Min, Some(_)) if is_money_aggregate => "MIN(value)",
        (AggregateOperation::Max, Some(_)) if is_money_aggregate => "MAX(value)",
        (AggregateOperation::Min, Some(_)) if temporal_aggregate.is_some() => "MIN(value)",
        (AggregateOperation::Max, Some(_)) if temporal_aggregate.is_some() => "MAX(value)",
        (AggregateOperation::Sum, Some(_)) => "SUM(value)::TEXT",
        (AggregateOperation::Min, Some(_)) => "MIN(value)::TEXT",
        (AggregateOperation::Max, Some(_)) => "MAX(value)::TEXT",
        (AggregateOperation::Count, Some(_)) => "COUNT(value)::TEXT",
        (AggregateOperation::CountDistinct, Some(_)) => "COUNT(DISTINCT value)::TEXT",
        (AggregateOperation::Any, Some(_)) => "BOOL_OR(value)::TEXT",
        (AggregateOperation::All, Some(_)) => "BOOL_AND(value)::TEXT",
        (AggregateOperation::CountRows | AggregateOperation::Exists, _) => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ccab61f615df",
                &[("v0", format!("{}", operation))],
            ));
        }
        _ => {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-81cc0cd970c1",
                &[("v0", format!("{}", operation))],
            ));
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
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-8975a0c291f7",
                &[
                    ("v0", format!("{}", target_table)),
                    ("v1", format!("{}", column.unwrap_or_default())),
                ],
            )
        })?;
        money_from_decimal(Decimal::ZERO, currency_code).map_err(Status::failed_precondition)?;
        Some(currency_code)
    } else {
        None
    };

    if path.is_empty()
        && (current_row_id.is_none()
            || column.is_none()
            || column.is_some_and(|column| row_data.contains_key(column)))
    {
        return pending_current_row_aggregate_value(operation, column, row_data, money_currency);
    }

    let pending_link = if let Some(first) = path
        .first()
        .filter(|hop| hop.fk_source_table == hop.from_table)
    {
        row_data
            .get(&first.fk_column)
            .map(|value| (first.fk_column.as_str(), value))
    } else {
        None
    };
    let (start_row_id, start_table, query_path) = if let Some((column, value)) = pending_link {
        if value.is_empty() {
            return empty_aggregate_value(operation, money_currency);
        }
        let row_id = value.parse::<i64>().map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-7c907eacb149",
                &[("v0", format!("{}", column))],
            )
        })?;
        (row_id, path[0].to_table.as_str(), &path[1..])
    } else if let Some(row_id) = current_row_id {
        (row_id, current_table, path)
    } else {
        return empty_aggregate_value(operation, money_currency);
    };

    let mut sources = HashMap::new();
    for table in
        std::iter::once(start_table).chain(query_path.iter().map(|hop| hop.to_table.as_str()))
    {
        if !sources.contains_key(table) {
            sources.insert(
                table.to_string(),
                crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
                    &mut **tx,
                    schema_name,
                    table,
                )
                .await?,
            );
        }
    }
    let reachable = reachable_rows_sql(
        schema_name,
        start_table,
        target_table,
        query_path,
        column,
        &sources,
    )?;

    let sql = format!(
        "SELECT {} AS value FROM ({}) reachable",
        expression, reachable
    );
    if let Some(currency_code) = money_currency {
        let money_row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(start_row_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Related aggregate failed: {}", error))
            })?;
        return match read_optional_money(&money_row, "value", currency_code)? {
            Some(money) => Ok(ScriptValue::Money(money)),
            None => Ok(ScriptValue::Plain(String::new())),
        };
    }
    if let Some(temporal_type) = temporal_aggregate {
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(start_row_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Related aggregate failed: {}", error))
            })?;
        return Ok(ScriptValue::Plain(read_temporal_text(
            &row,
            "value",
            temporal_type,
            InstantText::Canonical,
        )?));
    }

    let raw_value = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
        .bind(start_row_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Related aggregate failed: {}", error)))?;

    match operation {
        AggregateOperation::Exists => Ok(ScriptValue::Plain(
            (raw_value.as_deref().unwrap_or("0") != "0").to_string(),
        )),
        AggregateOperation::Sum
        | AggregateOperation::Min
        | AggregateOperation::Max
        | AggregateOperation::Any
        | AggregateOperation::All => Ok(ScriptValue::Plain(raw_value.unwrap_or_default())),
        _ => raw_value.map(ScriptValue::Plain).ok_or_else(|| {
            crate::error::internal(format!(
                "Aggregate '{}' returned no value for table '{}'",
                operation, target_table
            ))
        }),
    }
}

fn pending_current_row_aggregate_value(
    operation: AggregateOperation,
    column: Option<&str>,
    row_data: &PhysicalRow<String>,
    money_currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    if operation == AggregateOperation::CountRows {
        return Ok(ScriptValue::Plain("1".to_string()));
    }
    if operation == AggregateOperation::Exists {
        return Ok(ScriptValue::Plain("true".to_string()));
    }

    let value = column
        .and_then(|column| row_data.get(column))
        .filter(|value| !value.is_empty())
        .map(String::as_str);
    match (operation, money_currency) {
        (AggregateOperation::Count | AggregateOperation::CountDistinct, _) => Ok(
            ScriptValue::Plain(if value.is_some() { "1" } else { "0" }.to_string()),
        ),
        (AggregateOperation::Sum, Some(currency_code)) => {
            money_aggregate_value(value.unwrap_or("0"), currency_code)
        }
        (AggregateOperation::Min | AggregateOperation::Max, Some(currency_code)) => match value {
            Some(value) => money_aggregate_value(value, currency_code),
            None => Ok(ScriptValue::Plain(String::new())),
        },
        (
            AggregateOperation::Sum
            | AggregateOperation::Min
            | AggregateOperation::Max
            | AggregateOperation::Any
            | AggregateOperation::All,
            _,
        ) => Ok(ScriptValue::Plain(value.unwrap_or_default().to_string())),
        (operation, _) => Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-81cc0cd970c1",
            &[("v0", format!("{}", operation))],
        )),
    }
}

fn empty_aggregate_value(
    operation: AggregateOperation,
    money_currency: Option<&str>,
) -> Result<ScriptValue, Status> {
    match (operation, money_currency) {
        (
            AggregateOperation::Count
            | AggregateOperation::CountDistinct
            | AggregateOperation::CountRows,
            _,
        ) => Ok(ScriptValue::Plain("0".to_string())),
        (AggregateOperation::Exists, _) => Ok(ScriptValue::Plain("false".to_string())),
        (AggregateOperation::Sum, Some(currency_code)) => money_aggregate_value("0", currency_code),
        (
            AggregateOperation::Sum
            | AggregateOperation::Min
            | AggregateOperation::Max
            | AggregateOperation::Any
            | AggregateOperation::All,
            _,
        ) => Ok(ScriptValue::Plain(String::new())),
    }
}

fn money_aggregate_value(value: &str, currency_code: &str) -> Result<ScriptValue, Status> {
    let amount = parse_decimal_exact(value).map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-5566ec861a4a",
            &[("v0", format!("{}", value))],
        )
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
    sources: &HashMap<String, String>,
) -> Result<String, Status> {
    ensure_identifier(schema_name, "schema")?;
    ensure_table_identifier(start_table)?;
    ensure_table_identifier(target_table)?;
    if let Some(column) = physical_column {
        ensure_identifier(column, "physical column")?;
    }
    for hop in path {
        ensure_table_identifier(&hop.to_table)?;
        ensure_identifier(&hop.fk_column, "relationship foreign key")?;
    }

    let source = |table: &str| {
        sources
            .get(table)
            .ok_or_else(|| crate::error::internal("Missing relationship table source"))
    };
    let mut sql = format!(
        "SELECT DISTINCT t{}.id{} FROM {} t0",
        path.len(),
        physical_column
            .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
            .unwrap_or_default(),
        source(start_table)?,
    );
    for (index, hop) in path.iter().enumerate() {
        let condition = if hop.fk_source_table == hop.from_table {
            format!("t{}.id = t{}.\"{}\"", index + 1, index, hop.fk_column)
        } else {
            format!("t{}.\"{}\" = t{}.id", index + 1, hop.fk_column, index)
        };
        sql.push_str(&format!(
            " JOIN {} t{} ON {} AND t{}.deleted = FALSE",
            source(&hop.to_table)?,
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
    if field_type.is_some_and(|field_type| crate::capabilities::registry().decimal_type(field_type))
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-c97d41445d19",
        ));
    }
    if field_type.is_some_and(|field_type| field_type.eq_ignore_ascii_case("money")) {
        let currency = currency.ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-c8717a5eb368")
        })?;
        let amount = parse_decimal_exact(value).map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-5566ec861a4a",
                &[("v0", format!("{}", value))],
            )
        })?;
        return money_from_decimal(amount, currency)
            .map(ScriptValue::Money)
            .map_err(Status::failed_precondition);
    }

    if matches!(
        field_type.map(normalize_data_type).as_deref(),
        Some("BOOLEAN" | "BOOL")
    ) {
        match value.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "on" => return Ok(ScriptValue::Boolean(true)),
            "false" | "f" | "0" | "no" | "off" => return Ok(ScriptValue::Boolean(false)),
            _ => {}
        }
    }
    Ok(ScriptValue::Plain(value.to_string()))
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
    if crate::catalog::shared::object_naming::is_physical_identifier(identifier) {
        Ok(())
    } else {
        Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-910e1ce262c8",
            &[
                ("v0", format!("{}", kind)),
                ("v1", format!("{}", identifier)),
            ],
        ))
    }
}

fn ensure_table_identifier(identifier: &str) -> Result<(), Status> {
    crate::table_definition::operations::post_table_definition::validate_table_identifier(
        identifier,
        TableIdentifierKind::Reference {
            label: "Stored table name",
        },
    )
    .map(|_| ())
    .map_err(|_| {
        crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-6a6afc04b21d",
            &[("v0", format!("{}", identifier))],
        )
    })
}

fn internal_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Failed to read script dependency: {}", error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn script_target_metadata_decodes_by_name_not_position(pool: sqlx::PgPool) {
        let target = sqlx::query_as::<_, ScriptTargetMetadata>(
            "SELECT '13'::text AS physical_name, 'half_up'::text AS rounding, 'EUR'::text AS currency, 'money'::text AS target_column_type",
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(target.target_column_type, "money");
        assert_eq!(target.currency.as_deref(), Some("EUR"));
        assert_eq!(target.physical_name, "13");
        assert_eq!(
            target.rounding,
            common::proto::komp_ac::table_definition::MoneyRounding::HalfUp
        );

        for invalid in ["", "NONE", "half-up", "unknown"] {
            let row = sqlx::query(
                r#"
                SELECT '13'::text AS physical_name,
                    $1::text AS rounding,
                    'EUR'::text AS currency,
                    'money'::text AS target_column_type
                "#,
            )
            .bind(invalid)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                <ScriptTargetMetadata as sqlx::FromRow<'_, sqlx::postgres::PgRow>>::from_row(&row)
                    .is_err()
            );
            assert!(crate::column_types::money::read_rounding(&row, "rounding").is_err());
        }
    }

    #[test]
    fn boolean_script_inputs_preserve_their_type() {
        for field_type in ["boolean", "BOOL"] {
            for (raw, expected) in [
                ("true", true),
                ("t", true),
                ("1", true),
                ("yes", true),
                ("ON", true),
                ("false", false),
                ("f", false),
                ("0", false),
                ("no", false),
                ("OFF", false),
            ] {
                let value = script_value(raw, Some(field_type), None).unwrap();
                let context = SteelContext::new(
                    HashMap::from([(("orders".to_string(), "approved".to_string()), value)]),
                    HashMap::new(),
                    HashSet::new(),
                    None,
                );
                assert!(matches!(
                    context.steel_get_column("orders", "approved").unwrap(),
                    steel::rvals::SteelVal::BoolV(actual) if actual == expected
                ));
            }
        }
        for raw in ["true", "false", "#true", "#false"] {
            assert!(matches!(
                script_value(raw, Some("text"), None).unwrap(),
                ScriptValue::Plain(value) if value == raw
            ));
        }
    }

    #[tokio::test]
    async fn boolean_script_inputs_branch_correctly_in_all_execution_modes() {
        use crate::steel::execution::{execute_script, execute_script_with_reused_engine};

        let script = r#"(if (steel_get_column "orders" "approved") "yes" "no")"#;
        for mode in 0..2 {
            for (raw, expected) in [("false", "no"), ("true", "yes"), ("false", "no")] {
                let context = SteelContext::new(
                    HashMap::from([(
                        ("orders".to_string(), "approved".to_string()),
                        script_value(raw, Some("boolean"), None).unwrap(),
                    )]),
                    HashMap::new(),
                    HashSet::new(),
                    None,
                );
                let result = match mode {
                    0 => execute_script(script.to_string(), "STRINGS", context).await,
                    _ => {
                        execute_script_with_reused_engine(script.to_string(), "STRINGS", context)
                            .await
                    }
                }
                .unwrap();
                let (values, effects) = result.into_strings_and_ledger_effects();
                assert_eq!(values, vec![expected.to_string()], "execution mode {mode}");
                assert!(effects.is_empty());
            }
        }
    }

    #[test]
    fn script_snapshot_sql_accepts_supported_table_names() {
        for table_name in ["Invoices", "2026_Invoices", "Invoice-Lines", "sales_2026"] {
            let source = crate::catalog::shared::schema_qualifier::qualified_table_name(
                "finance", table_name,
            );
            let sql = dependency_column_sql(&source, "1", false, false)
                .expect("supported table name must remain usable by Steel");

            assert!(sql.contains(&format!("\"finance\".\"{table_name}\"")));
        }
    }

    #[test]
    fn aggregate_reachability_uses_physical_columns_and_filters_deleted_rows() {
        let path = vec![RelationshipHop {
            from_table: "invoice".to_string(),
            to_table: "item".to_string(),
            fk_source_table: "item".to_string(),
            fk_column: "4".to_string(),
        }];

        let sql = reachable_rows_sql(
            "finance",
            "invoice",
            "item",
            &path,
            Some("column_2"),
            &HashMap::from([
                ("invoice".into(), "\"finance\".\"invoice\"".into()),
                ("item".into(), "\"finance\".\"item\"".into()),
            ]),
        )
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

        let error = reachable_rows_sql(
            "finance",
            "invoice",
            "payment",
            &path,
            None,
            &HashMap::from([
                ("invoice".into(), "\"finance\".\"invoice\"".into()),
                ("item".into(), "\"finance\".\"item\"".into()),
            ]),
        )
        .expect_err("wrong terminal table must be rejected");

        assert_eq!(error.code(), tonic::Code::Internal);
        assert!(
            error
                .message()
                .starts_with("Internal server error (reference: ")
        );
        assert!(
            !error
                .message()
                .contains("Stored aggregate path ends at the wrong table")
        );
    }

    #[test]
    fn pending_current_row_aggregates_use_the_unsaved_row() {
        let row_data =
            PhysicalRow::from_storage(HashMap::from([("amount".to_string(), "12.50".to_string())]));

        let ScriptValue::Plain(sum) = pending_current_row_aggregate_value(
            AggregateOperation::Sum,
            Some("amount"),
            &row_data,
            None,
        )
        .expect("pending sum should use the current value") else {
            panic!("plain pending sum expected");
        };
        let ScriptValue::Plain(count_rows) = pending_current_row_aggregate_value(
            AggregateOperation::CountRows,
            None,
            &row_data,
            None,
        )
        .expect("pending row should count itself") else {
            panic!("plain row count expected");
        };

        assert_eq!(sum, "12.50");
        assert_eq!(count_rows, "1");
    }

    #[test]
    fn pending_unreachable_relationship_uses_empty_set_aggregates() {
        let ScriptValue::Plain(count_rows) =
            empty_aggregate_value(AggregateOperation::CountRows, None)
                .expect("an unreachable pending relationship should contain no rows")
        else {
            panic!("plain row count expected");
        };
        let ScriptValue::Plain(exists) = empty_aggregate_value(AggregateOperation::Exists, None)
            .expect("an unreachable pending relationship should not exist")
        else {
            panic!("plain existence value expected");
        };
        let ScriptValue::Money(sum) = empty_aggregate_value(AggregateOperation::Sum, Some("EUR"))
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
