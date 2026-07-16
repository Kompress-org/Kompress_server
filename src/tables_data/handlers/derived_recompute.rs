use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::RecomputedRow;
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use tonic::Status;

use crate::shared::money::{round_money, stored_rounding};
use crate::steel::server::execution::{self, Value};
use crate::table_definition::models::map_field_type;
use crate::table_script::handlers::dependency_analyzer::{RelationshipHop, ScriptDependencyContext};

const MAX_PROPAGATED_CHANGES: usize = 10_000;

#[derive(Debug, Clone)]
pub struct FieldChange {
    pub table_id: i64,
    pub table_name: String,
    pub row_id: i64,
    pub columns: HashSet<String>,
    pub initialize_derived_columns: bool,
    pub previous_context: Option<HashMap<String, String>>,
    pub deleted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedRow {
    pub table_name: String,
    pub row_id: i64,
    pub row_revision: i64,
}

pub fn recomputed_row_responses(rows: &[ChangedRow]) -> Vec<RecomputedRow> {
    let mut responses = rows
        .iter()
        .map(|row| RecomputedRow {
            table_name: row.table_name.clone(),
            row_id: row.row_id,
            row_revision: row.row_revision,
        })
        .collect::<Vec<_>>();
    responses.sort_by(|left, right| {
        left.table_name
            .cmp(&right.table_name)
            .then(left.row_id.cmp(&right.row_id))
    });
    responses
}

// TODO(multiclient-computed-refresh): After their transaction commits, mutation handlers can
// publish the directly changed row plus these derived rows as invalidations. See
// docs/multiclient_computed_refresh.md; never publish from inside propagation before commit.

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

fn reachable_rows_sql(
    schema_name: &str,
    owner_table: &str,
    path: &[RelationshipHop],
    physical_column: Option<&str>,
) -> String {
    let mut sql = format!(
        "SELECT DISTINCT t{}.id{} FROM \"{}\".\"{}\" t0",
        path.len(),
        physical_column
            .map(|column| format!(", t{}.\"{}\" AS value", path.len(), column))
            .unwrap_or_default(),
        schema_name,
        owner_table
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
    sql
}

enum StoredValue {
    Null,
    Text(String),
    Boolean(bool),
    Integer(i32),
    Decimal(Decimal),
}

impl StoredValue {
    fn as_context_string(&self) -> String {
        match self {
            StoredValue::Null => String::new(),
            StoredValue::Text(value) => value.clone(),
            StoredValue::Boolean(value) => value.to_string(),
            StoredValue::Integer(value) => value.to_string(),
            StoredValue::Decimal(value) => value.to_string(),
        }
    }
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
    let mut changed_rows = HashMap::new();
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
        let source_context = match load_row_context(tx, schema_name, &source_meta, change.row_id).await {
            Ok(context) => context,
            Err(error) => match &change.previous_context {
                Some(context) => context.clone(),
                None => return Err(error),
            },
        };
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

                let aggregate_values = prepare_related_aggregate_values(
                    tx,
                    schema_name,
                    rule.id,
                    &rule.owner_table_name,
                    target_row_id,
                    &target_context,
                )
                .await?;

                let Value::Strings(mut output) = execution::execute_script_with_overrides(
                    rule.script.clone(),
                    "STRINGS",
                    Arc::new(db_pool.clone()),
                    schema_id,
                    schema_name.to_string(),
                    rule.owner_table_name.clone(),
                    Some(target_row_id),
                    target_context.clone(),
                    overrides.clone(),
                    aggregate_values,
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
                if current_value.is_empty() && matches!(&new_value, StoredValue::Null) {
                    continue;
                }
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

                let row_revision = update_derived_value(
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
                changed_rows.insert(
                    (target_meta.name.clone(), target_row_id),
                    ChangedRow {
                        table_name: target_meta.name.clone(),
                        row_id: target_row_id,
                        row_revision,
                    },
                );
                queue.push_back(FieldChange {
                    table_id: target_meta.id,
                    table_name: target_meta.name.clone(),
                    row_id: target_row_id,
                    columns: HashSet::from([rule.target_column.clone()]),
                    initialize_derived_columns: false,
                    previous_context: None,
                    deleted: false,
                });
            }
        }
    }

    Ok(changed_rows.into_values().collect())
}

async fn prepare_related_aggregate_values(
    tx: &mut Transaction<'_, Postgres>,
    schema_name: &str,
    script_id: i64,
    owner_table: &str,
    owner_row_id: i64,
    _owner_context: &HashMap<String, String>,
) -> Result<HashMap<(String, String, String, String), String>, Status> {
    let rows = sqlx::query(
        r#"SELECT target.table_name, dependency.context_info
           FROM script_dependencies dependency
           JOIN table_definitions target ON target.id = dependency.target_table_id
           WHERE dependency.script_id = $1
             AND dependency.dependency_type = 'related_aggregate'"#,
    )
    .bind(script_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| Status::internal(format!("Failed to load aggregate dependencies: {}", error)))?;

    let mut values = HashMap::new();
    for row in rows {
        let table: String = row.try_get("table_name").map_err(internal_row_error)?;
        let context: serde_json::Value = row.try_get("context_info").map_err(internal_row_error)?;
        let ScriptDependencyContext::RelatedAggregate {
            operation,
            column,
            via_table,
            path,
        } = serde_json::from_value(context)
            .map_err(|error| Status::internal(format!("Invalid aggregate dependency: {}", error)))?
        else {
            continue;
        };
        let (expression, physical_column) = match (operation.as_str(), column.as_deref()) {
            ("count_rows", None) => ("COUNT(*)::TEXT".to_string(), None),
            ("exists", None) => ("COUNT(*)::TEXT".to_string(), None),
            (operation, Some(column)) => {
                let physical = sqlx::query_scalar::<_, String>(
                    r#"SELECT column_meta.physical_name
                       FROM table_definition_columns column_meta
                       JOIN table_definitions table_meta ON table_meta.id = column_meta.table_definition_id
                       JOIN schemas schema_meta ON schema_meta.id = table_meta.schema_id
                       WHERE schema_meta.name = $1
                         AND table_meta.table_name = $2
                         AND column_meta.display_name = $3"#,
                )
                .bind(schema_name)
                .bind(&table)
                .bind(column)
                .fetch_one(&mut **tx)
                .await
                .map_err(|error| Status::internal(format!("Failed to resolve aggregate column: {}", error)))?;
                let expression = match operation {
                    "sum" => "SUM(value)::TEXT".to_string(),
                    "min" => "MIN(value)::TEXT".to_string(),
                    "max" => "MAX(value)::TEXT".to_string(),
                    "count" => "COUNT(value)::TEXT".to_string(),
                    "count_distinct" => "COUNT(DISTINCT value)::TEXT".to_string(),
                    "any" => "BOOL_OR(value)::TEXT".to_string(),
                    "all" => "BOOL_AND(value)::TEXT".to_string(),
                    _ => return Err(Status::invalid_argument(format!(
                        "Unsupported related aggregate operation '{}'",
                        operation
                    ))),
                };
                (expression, Some(physical))
            }
            _ => return Err(Status::invalid_argument(format!(
                "Aggregate '{}' has invalid column arguments",
                operation
            ))),
        };
        let reachable = reachable_rows_sql(
            schema_name,
            owner_table,
            &path,
            physical_column.as_deref(),
        );
        let sql = format!("SELECT {} FROM ({}) reachable", expression, reachable);
        let raw_value = sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
            .bind(owner_row_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| Status::internal(format!("Related aggregate failed: {}", error)))?;
        let value = match operation.as_str() {
            "exists" => (raw_value
                .as_deref()
                .ok_or_else(|| Status::internal("Exists aggregate returned no value"))?
                != "0")
                .to_string(),
            "sum" | "min" | "max" | "any" | "all" => raw_value.unwrap_or_default(),
            _ => raw_value.ok_or_else(|| {
                Status::internal(format!(
                    "Aggregate '{}' returned no value for table '{}'",
                    operation, table
                ))
            })?,
        };
        values.insert(
            (operation, table, column.unwrap_or_default(), via_table),
            value,
        );
    }
    Ok(values)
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
             AND (
                 sd.target_table_id = $1
                 OR ts.table_definitions_id = $1
                 OR EXISTS (
                     SELECT 1
                     FROM jsonb_array_elements(COALESCE(sd.context_info->'path', '[]'::jsonb)) hop
                     WHERE hop->>'from_table' = $2 OR hop->>'to_table' = $2
                 )
             )
           ORDER BY ts.id"#,
    )
    .bind(change.table_id)
    .bind(&change.table_name)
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

        let dependency_changed = if change.deleted && owner_table_id == change.table_id {
            false
        } else if change.initialize_derived_columns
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
            (
                Some(ScriptDependencyContext::RelatedAggregate {
                    operation,
                    column,
                    path,
                    ..
                }),
                Some(dependency_table_name),
            ) => {
                let table_is_on_path = path.iter().any(|hop| {
                    hop.from_table == change.table_name || hop.to_table == change.table_name
                });
                if owner_table_id == change.table_id {
                    change.initialize_derived_columns
                        || path.first().is_some_and(|hop| change.columns.contains(&hop.fk_column))
                } else if dependency_table_name == change.table_name {
                    change.initialize_derived_columns
                        || column
                            .as_ref()
                            .is_some_and(|column| change.columns.contains(column))
                        || matches!(operation.as_str(), "count_rows" | "exists")
                        || path.last().is_some_and(|hop| change.columns.contains(&hop.fk_column))
                } else if table_is_on_path {
                    change.deleted
                        || change.initialize_derived_columns
                        || path.iter().any(|hop| {
                            hop.fk_source_table == change.table_name
                                && change.columns.contains(&hop.fk_column)
                        })
                } else {
                    false
                }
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
        Some(ScriptDependencyContext::RelatedAggregate { path, .. }) => {
            let tables = std::iter::once(rule.owner_table_name.as_str())
                .chain(path.iter().map(|hop| hop.to_table.as_str()))
                .collect::<Vec<_>>();
            let positions = tables
                .iter()
                .enumerate()
                .filter_map(|(index, table)| (**table == change.table_name).then_some(index))
                .collect::<Vec<_>>();
            let [position] = positions.as_slice() else {
                return Err(Status::failed_precondition(format!(
                    "Stored aggregate path does not uniquely contain table '{}'",
                    change.table_name
                )));
            };
            if *position == 0 {
                return Ok(vec![change.row_id]);
            }

            let query_owners = |start_table: &str, prefix: &[RelationshipHop]| {
                let mut sql = format!("SELECT DISTINCT t{}.id FROM \"{}\".\"{}\" t0", prefix.len(), schema_name, start_table);
                for (index, hop) in prefix.iter().rev().enumerate() {
                    let condition = if hop.fk_source_table == hop.from_table {
                        format!("t{}.\"{}\" = t{}.id", index + 1, hop.fk_column, index)
                    } else {
                        format!("t{}.id = t{}.\"{}\"", index + 1, index, hop.fk_column)
                    };
                    sql.push_str(&format!(
                        " JOIN \"{}\".\"{}\" t{} ON {} AND t{}.deleted = FALSE",
                        schema_name,
                        hop.from_table,
                        index + 1,
                        condition,
                        index + 1
                    ));
                }
                sql.push_str(" WHERE t0.id = $1 ORDER BY 1");
                sql
            };

            let prefix = &path[..*position];
            let sql = query_owners(&change.table_name, prefix);
            let mut owners = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                .bind(change.row_id)
                .fetch_all(&mut **tx)
                .await
                .map_err(|error| Status::internal(format!("Failed to resolve aggregate owner rows: {}", error)))?
                .into_iter()
                .collect::<HashSet<_>>();

            let previous_hop = &path[*position - 1];
            if previous_hop.fk_source_table == change.table_name {
                if let Some(previous_id) = change.previous_context.as_ref()
                    .and_then(|context| context.get(&previous_hop.fk_column))
                    .and_then(|value| value.parse::<i64>().ok())
                {
                    if *position == 1 {
                        owners.insert(previous_id);
                    } else {
                        let sql = query_owners(&previous_hop.from_table, &path[..*position - 1]);
                        owners.extend(
                            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                                .bind(previous_id)
                                .fetch_all(&mut **tx)
                                .await
                                .map_err(|error| Status::internal(format!("Failed to resolve previous aggregate owners: {}", error)))?,
                        );
                    }
                }
            }
            Ok(owners.into_iter().collect())
        }
        None => Ok(Vec::new()),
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
    if value.is_empty() {
        return Ok(StoredValue::Null);
    }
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
) -> Result<i64, Status> {
    let sql = format!(
        "UPDATE \"{}\".\"{}\" SET \"{}\" = $1 WHERE id = $2 RETURNING row_revision",
        schema_name, table_name, physical_column
    );
    let result = match value {
        StoredValue::Null => {
            let sql = format!(
                "UPDATE \"{}\".\"{}\" SET \"{}\" = NULL WHERE id = $1 RETURNING row_revision",
                schema_name, table_name, physical_column
            );
            sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                .bind(row_id)
                .fetch_optional(&mut **tx)
                .await
        }
        StoredValue::Text(value) => sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await,
        StoredValue::Boolean(value) => sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await,
        StoredValue::Integer(value) => sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await,
        StoredValue::Decimal(value) => sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
            .bind(value)
            .bind(row_id)
            .fetch_optional(&mut **tx)
            .await,
    }
    .map_err(|error| Status::internal(format!("Failed to store derived value: {}", error)))?;

    result.ok_or_else(|| Status::not_found("Derived target row no longer exists"))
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
