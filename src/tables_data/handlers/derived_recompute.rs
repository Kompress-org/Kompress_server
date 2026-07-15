use common::proto::komp_ac::table_definition::ColumnDefinition;
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use tonic::Status;

use crate::shared::money::{round_money, stored_rounding};
use crate::steel::server::execution::{self, Value};
use crate::table_definition::models::map_field_type;
use crate::table_script::handlers::dependency_analyzer::ScriptDependencyContext;

const MAX_PROPAGATED_CHANGES: usize = 10_000;

#[derive(Debug, Clone)]
pub struct FieldChange {
    pub table_id: i64,
    pub table_name: String,
    pub row_id: i64,
    pub columns: HashSet<String>,
    pub initialize_derived_columns: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChangedRow {
    pub table_name: String,
    pub row_id: i64,
}

#[derive(Clone)]
struct ColumnMeta {
    physical_name: String,
    display_name: String,
    field_type: String,
    rounding: String,
}

struct TableMeta {
    id: i64,
    name: String,
    base_currency: Option<String>,
    columns: Vec<ColumnMeta>,
    linked_tables: Vec<String>,
}

struct DerivedRule {
    id: i64,
    owner_table_id: i64,
    owner_table_name: String,
    target_column: String,
    target_column_type: String,
    script: String,
    dependency_table_name: Option<String>,
    context: Option<ScriptDependencyContext>,
}

enum StoredValue {
    Text(String),
    Boolean(bool),
    Integer(i32),
    Decimal(Decimal),
}

impl StoredValue {
    fn as_context_string(&self) -> String {
        match self {
            StoredValue::Text(value) => value.clone(),
            StoredValue::Boolean(value) => value.to_string(),
            StoredValue::Integer(value) => value.to_string(),
            StoredValue::Decimal(value) => value.to_string(),
        }
    }
}

pub async fn reject_direct_recomputed_columns(
    db_pool: &PgPool,
    table_definition_id: i64,
    columns: impl Iterator<Item = &String>,
) -> Result<(), Status> {
    let supplied = columns.map(String::as_str).collect::<HashSet<_>>();
    if supplied.is_empty() {
        return Ok(());
    }

    let rows = sqlx::query(
        r#"SELECT target_column
           FROM table_scripts
           WHERE table_definitions_id = $1
             AND recompute_on_dependency_change = TRUE"#,
    )
    .bind(table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| Status::internal(format!("Failed to load recomputed columns: {}", error)))?;

    for row in rows {
        let target: String = row
            .try_get("target_column")
            .map_err(|error| Status::internal(format!("Failed to read recomputed column: {}", error)))?;
        if supplied.contains(target.as_str()) {
            return Err(Status::invalid_argument(format!(
                "Column '{}' is recomputed from its dependencies and cannot be written directly",
                target
            )));
        }
    }

    Ok(())
}

pub async fn propagate_derived_changes(
    tx: &mut Transaction<'_, Postgres>,
    db_pool: &PgPool,
    schema_id: i64,
    schema_name: &str,
    initial_change: FieldChange,
) -> Result<Vec<ChangedRow>, Status> {
    let mut queue = VecDeque::from([initial_change]);
    let mut overrides = HashMap::new();
    let mut changed_rows = HashSet::new();
    let mut processed = 0usize;

    while let Some(change) = queue.pop_front() {
        processed += 1;
        if processed > MAX_PROPAGATED_CHANGES {
            return Err(Status::failed_precondition(
                "Derived recomputation exceeded the maximum propagation limit",
            ));
        }

        let rules = load_affected_rules(tx, &change).await?;
        if rules.is_empty() {
            continue;
        }

        let source_meta = load_table_meta(tx, change.table_id).await?;
        let source_context = load_row_context(tx, schema_name, &source_meta, change.row_id).await?;
        add_context_overrides(
            &mut overrides,
            &source_meta.name,
            change.row_id,
            &source_context,
        );

        let mut scheduled = HashSet::new();

        for rule in rules {
            for target_row_id in resolve_target_rows(tx, schema_name, &change, &rule).await? {
                if !scheduled.insert((rule.id, target_row_id)) {
                    continue;
                }

                let target_meta = load_table_meta(tx, rule.owner_table_id).await?;
                let mut target_context =
                    load_row_context(tx, schema_name, &target_meta, target_row_id).await?;
                apply_row_overrides(
                    &overrides,
                    &target_meta.name,
                    target_row_id,
                    &mut target_context,
                );

                let Value::Strings(mut output) = execution::execute_script_with_overrides(
                    rule.script.clone(),
                    "STRINGS",
                    Arc::new(db_pool.clone()),
                    schema_id,
                    schema_name.to_string(),
                    rule.owner_table_name.clone(),
                    target_context.clone(),
                    overrides.clone(),
                )
                .await
                .map_err(|error| {
                    Status::invalid_argument(format!(
                        "Derived script execution failed for '{}.{}': {}",
                        rule.owner_table_name, rule.target_column, error
                    ))
                })?;

                let script_value = output
                    .pop()
                    .ok_or_else(|| Status::internal("Derived script returned no values"))?;
                let column = target_meta
                    .columns
                    .iter()
                    .find(|column| column.display_name == rule.target_column)
                    .ok_or_else(|| {
                        Status::internal(format!(
                            "Derived target column '{}.{}' no longer exists",
                            target_meta.name, rule.target_column
                        ))
                    })?;
                let sql_type = map_field_type(&rule.target_column_type)?;
                let new_value = normalize_value(
                    &script_value,
                    &sql_type,
                    column,
                    target_meta.base_currency.as_deref(),
                )?;
                let current_value = target_context
                    .get(&rule.target_column)
                    .cloned()
                    .unwrap_or_default();
                if !current_value.is_empty() {
                    let current_value = normalize_value(
                        &current_value,
                        &sql_type,
                        column,
                        target_meta.base_currency.as_deref(),
                    )?;
                    if current_value.as_context_string() == new_value.as_context_string() {
                        continue;
                    }
                }

                update_derived_value(
                    tx,
                    schema_name,
                    &target_meta.name,
                    &column.physical_name,
                    target_row_id,
                    &new_value,
                )
                .await?;

                let context_value = new_value.as_context_string();
                overrides.insert(
                    (
                        target_meta.name.clone(),
                        target_row_id,
                        rule.target_column.clone(),
                    ),
                    context_value,
                );
                changed_rows.insert(ChangedRow {
                    table_name: target_meta.name.clone(),
                    row_id: target_row_id,
                });
                queue.push_back(FieldChange {
                    table_id: target_meta.id,
                    table_name: target_meta.name.clone(),
                    row_id: target_row_id,
                    columns: HashSet::from([rule.target_column.clone()]),
                    initialize_derived_columns: false,
                });
            }
        }
    }

    Ok(changed_rows.into_iter().collect())
}

async fn load_affected_rules(
    tx: &mut Transaction<'_, Postgres>,
    change: &FieldChange,
) -> Result<Vec<DerivedRule>, Status> {
    let rows = sqlx::query(
        r#"SELECT ts.id, ts.table_definitions_id, ts.target_table, ts.target_column,
                  ts.target_column_type, ts.script, sd.dependency_type, sd.context_info,
                  dependency_table.table_name AS dependency_table_name
           FROM table_scripts ts
           LEFT JOIN script_dependencies sd ON sd.script_id = ts.id
           LEFT JOIN table_definitions dependency_table ON dependency_table.id = sd.target_table_id
           WHERE ts.recompute_on_dependency_change = TRUE
             AND (sd.target_table_id = $1 OR ts.table_definitions_id = $1)
           ORDER BY ts.id"#,
    )
    .bind(change.table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load derived dependencies: {}", error)))?;

    let mut rules = Vec::new();
    for row in rows {
        let context_value: Option<serde_json::Value> = row
            .try_get("context_info")
            .map_err(internal_row_error)?;
        let context = context_value
            .map(serde_json::from_value::<ScriptDependencyContext>)
            .transpose()
            .map_err(|error| Status::internal(format!("Invalid script dependency context: {}", error)))?;
        let dependency_table_name: Option<String> = row
            .try_get("dependency_table_name")
            .map_err(internal_row_error)?;
        let owner_table_id: i64 = row
            .try_get("table_definitions_id")
            .map_err(internal_row_error)?;

        let dependency_changed = if change.initialize_derived_columns
            && owner_table_id == change.table_id
        {
            true
        } else {
            match (&context, dependency_table_name.as_deref()) {
            (Some(ScriptDependencyContext::ColumnAccess { column }), Some(dependency_table_name)) => {
                (dependency_table_name == change.table_name && change.columns.contains(column))
                    || (owner_table_id == change.table_id
                        && dependency_table_name != change.table_name
                        && change
                            .columns
                            .contains(&format!("{}_id", dependency_table_name)))
            }
            (Some(ScriptDependencyContext::IndexedAccess { column, .. }), Some(dependency_table_name)) => {
                dependency_table_name == change.table_name && change.columns.contains(column)
            }
            _ => false,
            }
        };

        if !dependency_changed {
            continue;
        }

        rules.push(DerivedRule {
            id: row.try_get("id").map_err(internal_row_error)?,
            owner_table_id,
            owner_table_name: row.try_get("target_table").map_err(internal_row_error)?,
            target_column: row.try_get("target_column").map_err(internal_row_error)?,
            target_column_type: row
                .try_get("target_column_type")
                .map_err(internal_row_error)?,
            script: row.try_get("script").map_err(internal_row_error)?,
            dependency_table_name,
            context,
        });
    }

    Ok(rules)
}

async fn resolve_target_rows(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    change: &FieldChange,
    rule: &DerivedRule,
) -> Result<Vec<i64>, Status> {
    if rule.owner_table_id == change.table_id {
        return Ok(vec![change.row_id]);
    }

    match rule.context.as_ref() {
        Some(ScriptDependencyContext::ColumnAccess { .. }) => {
            let dependency_table_name = rule.dependency_table_name.as_deref().ok_or_else(|| {
                Status::internal("Derived column dependency is missing its table")
            })?;
            let sql = format!(
                "SELECT id FROM \"{}\".\"{}\" WHERE \"{}_id\" = $1 AND deleted = FALSE ORDER BY id FOR UPDATE",
                schema_name, rule.owner_table_name, dependency_table_name
            );
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                .bind(change.row_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(|error| Status::internal(format!("Failed to resolve derived rows: {}", error)))
        }
        Some(ScriptDependencyContext::IndexedAccess { index, .. }) => {
            if *index != change.row_id {
                return Ok(Vec::new());
            }
            let sql = format!(
                "SELECT id FROM \"{}\".\"{}\" WHERE deleted = FALSE ORDER BY id FOR UPDATE",
                schema_name, rule.owner_table_name
            );
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                .fetch_all(&mut **tx)
                .await
                .map_err(|error| Status::internal(format!("Failed to resolve indexed derived rows: {}", error)))
        }
        Some(ScriptDependencyContext::SqlQuery { .. }) | None => Ok(Vec::new()),
    }
}

async fn load_table_meta(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<TableMeta, Status> {
    let row = sqlx::query(
        "SELECT table_name, columns, base_currency FROM table_definitions WHERE id = $1",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load derived table metadata: {}", error)))?;
    let name: String = row.try_get("table_name").map_err(internal_row_error)?;
    let stored_columns: serde_json::Value = row.try_get("columns").map_err(internal_row_error)?;
    let stored_columns = serde_json::from_value::<Vec<ColumnDefinition>>(stored_columns)
        .map_err(|error| Status::internal(format!("Invalid stored column metadata: {}", error)))?;

    let mapping_rows = sqlx::query(
        r#"SELECT physical_name, display_name, field_type, rounding
           FROM table_definition_columns
           WHERE table_definition_id = $1
           ORDER BY ordinal"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load derived column mappings: {}", error)))?;
    if mapping_rows.len() != stored_columns.len() {
        return Err(Status::internal("Stored columns and physical column mappings differ"));
    }

    let columns = mapping_rows
        .into_iter()
        .map(|row| {
            Ok(ColumnMeta {
                physical_name: row.try_get("physical_name")?,
                display_name: row.try_get("display_name")?,
                field_type: row.try_get("field_type")?,
                rounding: row.try_get("rounding")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()
        .map_err(|error| Status::internal(format!("Failed to read derived column mapping: {}", error)))?;

    let linked_tables = sqlx::query_scalar::<_, String>(
        r#"SELECT linked.table_name
           FROM table_definition_links link
           JOIN table_definitions linked ON linked.id = link.linked_table_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load derived table links: {}", error)))?;

    Ok(TableMeta {
        id: table_id,
        name,
        base_currency: row.try_get("base_currency").map_err(internal_row_error)?,
        columns,
        linked_tables,
    })
}

async fn load_row_context(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    table: &TableMeta,
    row_id: i64,
) -> Result<HashMap<String, String>, Status> {
    let mut selections = table
        .columns
        .iter()
        .map(|column| {
            format!(
                "COALESCE(\"{}\"::TEXT, '') AS \"{}\"",
                column.physical_name, column.display_name
            )
        })
        .collect::<Vec<_>>();
    selections.extend(table.linked_tables.iter().map(|table_name| {
        format!(
            "COALESCE(\"{0}_id\"::TEXT, '') AS \"{0}_id\"",
            table_name
        )
    }));
    selections.push("deleted AS \"__derived_recompute_deleted\"".to_string());

    let sql = format!(
        "SELECT {} FROM \"{}\".\"{}\" WHERE id = $1 FOR UPDATE",
        selections.join(", "),
        schema_name,
        table.name
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(row_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|error| Status::internal(format!("Failed to load row for derived recomputation: {}", error)))?
        .ok_or_else(|| {
            Status::not_found(format!(
                "Required row '{}.{}' no longer exists",
                table.name, row_id
            ))
        })?;
    let deleted: bool = row
        .try_get("__derived_recompute_deleted")
        .map_err(internal_row_error)?;
    if deleted {
        return Err(Status::failed_precondition(format!(
            "Cannot recompute derived columns because required row '{}.{}' is deleted",
            table.name, row_id
        )));
    }

    let mut context = HashMap::new();
    for column in &table.columns {
        context.insert(
            column.display_name.clone(),
            row.try_get(column.display_name.as_str()).map_err(internal_row_error)?,
        );
    }
    for linked_table in &table.linked_tables {
        let column = format!("{}_id", linked_table);
        context.insert(
            column.clone(),
            row.try_get(column.as_str()).map_err(internal_row_error)?,
        );
    }
    Ok(context)
}

fn normalize_value(
    value: &str,
    sql_type: &str,
    column: &ColumnMeta,
    base_currency: Option<&str>,
) -> Result<StoredValue, Status> {
    match sql_type {
        "TEXT" => Ok(StoredValue::Text(value.to_string())),
        "BOOLEAN" => match value {
            "true" | "#true" | "t" | "1" => Ok(StoredValue::Boolean(true)),
            "false" | "#false" | "f" | "0" => Ok(StoredValue::Boolean(false)),
            _ => Err(Status::invalid_argument(format!(
                "Derived value for '{}' is not a boolean: {}",
                column.display_name, value
            ))),
        },
        "INTEGER" => value.parse::<i32>().map(StoredValue::Integer).map_err(|_| {
            Status::invalid_argument(format!(
                "Derived value for '{}' is not an integer: {}",
                column.display_name, value
            ))
        }),
        sql_type if sql_type.starts_with("NUMERIC") => {
            let mut decimal = Decimal::from_str(value).map_err(|_| {
                Status::invalid_argument(format!(
                    "Derived value for '{}' is not a decimal: {}",
                    column.display_name, value
                ))
            })?;
            if column.field_type.eq_ignore_ascii_case("money") {
                let currency = base_currency.ok_or_else(|| {
                    Status::internal("MONEY table is missing its base currency")
                })?;
                decimal = round_money(decimal, currency, stored_rounding(&column.rounding)?)?;
            }
            Ok(StoredValue::Decimal(decimal))
        }
        _ => Err(Status::invalid_argument(format!(
            "Unsupported derived target type: {}",
            sql_type
        ))),
    }
}

async fn update_derived_value(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    table_name: &str,
    physical_column: &str,
    row_id: i64,
    value: &StoredValue,
) -> Result<(), Status> {
    let sql = format!(
        "UPDATE \"{}\".\"{}\" SET \"{}\" = $1 WHERE id = $2",
        schema_name, table_name, physical_column
    );
    let result = match value {
        StoredValue::Text(value) => sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .execute(&mut **tx)
            .await,
        StoredValue::Boolean(value) => sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .execute(&mut **tx)
            .await,
        StoredValue::Integer(value) => sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .execute(&mut **tx)
            .await,
        StoredValue::Decimal(value) => sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .execute(&mut **tx)
            .await,
    }
    .map_err(|error| Status::internal(format!("Failed to store derived value: {}", error)))?;

    if result.rows_affected() != 1 {
        return Err(Status::not_found("Derived target row no longer exists"));
    }
    Ok(())
}

fn add_context_overrides(
    overrides: &mut HashMap<(String, i64, String), String>,
    table_name: &str,
    row_id: i64,
    context: &HashMap<String, String>,
) {
    for (column, value) in context {
        overrides.insert(
            (table_name.to_string(), row_id, column.clone()),
            value.clone(),
        );
    }
}

fn apply_row_overrides(
    overrides: &HashMap<(String, i64, String), String>,
    table_name: &str,
    row_id: i64,
    context: &mut HashMap<String, String>,
) {
    for ((override_table, override_row, column), value) in overrides {
        if override_table == table_name && *override_row == row_id {
            context.insert(column.clone(), value.clone());
        }
    }
}

fn internal_row_error(error: sqlx::Error) -> Status {
    Status::internal(format!("Failed to read derived metadata: {}", error))
}
