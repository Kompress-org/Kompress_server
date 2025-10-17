// src/steel/server/execution.rs

use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel::rvals::SteelVal;
use super::functions::SteelContext;
use steel_decimal::registry::FunctionRegistry;
use sqlx::PgPool;
use std::sync::Arc;
use std::collections::HashMap;
use thiserror::Error;
use tracing::{debug, error};
use regex::Regex; // NEW

#[derive(Debug)]
pub enum Value {
    Strings(Vec<String>),
}

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("Script execution failed: {0}")]
    RuntimeError(String),
    #[error("Type conversion error: {0}")]
    TypeConversionError(String),
    #[error("Unsupported target type: {0}")]
    UnsupportedType(String),
}

// NEW: upgrade steel_get_column -> steel_get_column_with_index using FK present in row_data
fn auto_promote_with_index(
    script: &str,
    current_table: &str,
    row_data: &HashMap<String, String>,
) -> String {
    // Matches: (steel_get_column "table" "column")
    let re = Regex::new(
        r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#,
    )
    .unwrap();

    re.replace_all(script, |caps: &regex::Captures| {
        let table = caps.get(1).unwrap().as_str();
        let column = caps.get(2).unwrap().as_str();

        // Only upgrade cross-table calls, if FK is present in the request data
        if table != current_table {
            let fk_key = format!("{}_id", table);
            if let Some(id_str) = row_data.get(&fk_key) {
                if let Ok(_) = id_str.parse::<i64>() {
                    return format!(
                        r#"(steel_get_column_with_index "{}" {} "{}")"#,
                        table, id_str, column
                    );
                }
            }
        }

        // Default: keep original call
        caps.get(0).unwrap().as_str().to_string()
    })
    .into_owned()
}

use common::proto::komp_ac::table_definition::ColumnDefinition;

// Converts row data boolean values to Steel script format during context initialization.
pub async fn convert_row_data_for_steel(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
    row_data: &mut HashMap<String, String>,
) -> Result<(), sqlx::Error> {
    let table_def = sqlx::query!(
        r#"
        SELECT columns FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
        schema_id,
        table_name
    )
    .fetch_optional(db_pool)
    .await?
    .ok_or_else(|| sqlx::Error::RowNotFound)?;

    // Parse column definitions to identify boolean columns
    if let Ok(columns) = serde_json::from_value::<Vec<ColumnDefinition>>(table_def.columns) {
        for col_def in columns {
            let normalized_type =
                col_def.field_type.to_uppercase().split('(').next().unwrap().to_string();

            if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
                if let Some(value) = row_data.get_mut(&col_def.name) {
                    *value = match value.to_lowercase().as_str() {
                        "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                        "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                        _ => value.clone(),
                    };
                }
            }
        }
    }

    Ok(())
}

pub async fn create_steel_context_with_boolean_conversion(
    current_table: String,
    schema_id: i64,
    schema_name: String,
    mut row_data: HashMap<String, String>,
    db_pool: Arc<PgPool>,
) -> Result<SteelContext, ExecutionError> {
    convert_row_data_for_steel(&db_pool, schema_id, &current_table, &mut row_data)
        .await
        .map_err(|e| {
            error!("Failed to convert row data for Steel: {}", e);
            ExecutionError::RuntimeError(format!("Failed to convert row data: {}", e))
        })?;

    Ok(SteelContext {
        current_table,
        schema_id,
        schema_name,
        row_data,
        db_pool,
    })
}

pub async fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();

    // Upgrade to with_index based on FK presence in the posted data
    let script = auto_promote_with_index(&script, &current_table, &row_data);

    let context = create_steel_context_with_boolean_conversion(
        current_table.clone(),
        schema_id,
        schema_name,
        row_data.clone(),
        db_pool.clone(),
    )
    .await?;

    let context = Arc::new(context);

    register_steel_functions(&mut vm, context.clone());
    register_decimal_math_functions(&mut vm);

    let mut define_script = String::new();
    for (key, value) in &context.row_data {
        define_script.push_str(&format!("(define {} \"{}\")\n", key, value));
    }

    if !define_script.is_empty() {
        vm.compile_and_run_raw_program(define_script)
            .map_err(|e| ExecutionError::RuntimeError(format!(
                "Failed to register variables: {}",
                e
            )))?;
    }

    FunctionRegistry::register_variables(&mut vm, context.row_data.clone());

    let results = vm
        .compile_and_run_raw_program(script.clone())
        .map_err(|e| {
            error!("Steel script execution failed: {}", e);
            error!("Script was: {}", script);
            error!("Available variables were: {:?}", context.row_data);
            ExecutionError::RuntimeError(e.to_string())
        })?;

    match target_type {
        "STRINGS" => process_string_results(results),
        _ => Err(ExecutionError::UnsupportedType(target_type.into())),
    }
}

fn register_steel_functions(vm: &mut Engine, context: Arc<SteelContext>) {
    debug!("Registering Steel functions with context");

    vm.register_fn("steel_get_column", {
        let ctx = context.clone();
        move |table: String, column: String| {
            debug!(
                "steel_get_column called with table: '{}', column: '{}'",
                table, column
            );
            ctx.steel_get_column(&table, &column)
                .map_err(|e| {
                    error!("steel_get_column failed: {:?}", e);
                    e.to_string()
                })
        }
    });

    vm.register_fn("steel_get_column_with_index", {
        let ctx = context.clone();
        move |table: String, index: i64, column: String| {
            debug!(
                "steel_get_column_with_index called with table: '{}', index: {}, column: '{}'",
                table, index, column
            );
            ctx.steel_get_column_with_index(&table, index, &column)
                .map_err(|e| {
                    error!("steel_get_column_with_index failed: {:?}", e);
                    e.to_string()
                })
        }
    });

    vm.register_fn("steel_query_sql", {
        let ctx = context.clone();
        move |query: String| {
            debug!("steel_query_sql called with query: '{}'", query);
            ctx.steel_query_sql(&query).map_err(|e| {
                error!("steel_query_sql failed: {:?}", e);
                e.to_string()
            })
        }
    });
}

fn register_decimal_math_functions(vm: &mut Engine) {
    debug!("Registering decimal math functions");
    FunctionRegistry::register_all(vm);
}

fn process_string_results(results: Vec<SteelVal>) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();

    for result in results {
        let result_str = match result {
            SteelVal::StringV(s) => s.to_string(),
            SteelVal::NumV(n) => n.to_string(),
            SteelVal::IntV(i) => i.to_string(),
            SteelVal::BoolV(b) => b.to_string(),
            _ => {
                error!("Unexpected result type: {:?}", result);
                return Err(ExecutionError::TypeConversionError(
                    format!("Expected string-convertible type, got {:?}", result),
                ));
            }
        };
        strings.push(result_str);
    }

    Ok(Value::Strings(strings))
}
