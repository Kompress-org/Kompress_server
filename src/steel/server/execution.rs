// src/steel/server/execution.rs

use super::functions::SteelContext;
use once_cell::sync::Lazy;
use regex::Regex;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use steel::rvals::SteelVal;
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel_decimal::registry::FunctionRegistry;
use thiserror::Error;
use tracing::{debug, error, warn};

// Compile regex once at startup - this is safe because the pattern is a constant
// Using .expect() here is idiomatic: if the pattern is invalid, it's a programmer error
static COLUMN_PATTERN: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#)
        .expect("COLUMN_PATTERN regex is invalid - this is a programmer error")
});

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

/// Upgrades steel_get_column to steel_get_column_with_index when FK is present in row_data.
/// This function never panics - it returns the original script if anything goes wrong.
fn auto_promote_with_index(
    script: &str,
    current_table: &str,
    row_data: &HashMap<String, String>,
) -> String {
    COLUMN_PATTERN
        .replace_all(script, |caps: &regex::Captures| {
            // Extract table and column from capture groups
            // These should always exist if the regex matched, but we handle the case safely
            let table = match caps.get(1) {
                Some(m) => m.as_str(),
                None => {
                    warn!("Regex matched but group 1 missing - this shouldn't happen");
                    return caps[0].to_string(); // FIXED: preserve exact original match
                }
            };

            let column = match caps.get(2) {
                Some(m) => m.as_str(),
                None => {
                    warn!("Regex matched but group 2 missing - this shouldn't happen");
                    return caps[0].to_string(); // FIXED: preserve exact original match
                }
            };

            // Only upgrade cross-table calls if FK is present in the request data
            if table != current_table {
                let fk_key = format!("{}_id", table);
                if let Some(id_str) = row_data.get(&fk_key) {
                    match id_str.parse::<i64>() {
                        Ok(id) => {
                            return format!(
                                r#"(steel_get_column_with_index "{}" {} "{}")"#,
                                table, id, column
                            );
                        }
                        Err(e) => {
                            debug!("FK value '{}' is not a valid i64: {}", id_str, e);
                        }
                    }
                }
            }

            // Default: keep original call
            caps[0].to_string() // FIXED: preserve exact original match
        })
        .into_owned()
}

use common::proto::komp_ac::table_definition::ColumnDefinition;

/// Converts row data boolean values to Steel script format during context initialization.
/// Returns an error if the table definition cannot be found or parsed.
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
    match serde_json::from_value::<Vec<ColumnDefinition>>(table_def.columns) {
        Ok(columns) => {
            for col_def in columns {
                // Safe split - split() always returns at least one element
                let normalized_type = col_def
                    .field_type
                    .to_uppercase()
                    .split('(')
                    .next()
                    .unwrap_or("") // Safe: split() always has at least one element
                    .to_string();

                if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
                    if let Some(value) = row_data.get_mut(&col_def.name) {
                        *value = match value.to_lowercase().as_str() {
                            "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                            "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                            _ => {
                                debug!("Unrecognized boolean value '{}' for column '{}', keeping as-is", 
                                       value, col_def.name);
                                value.clone()
                            }
                        };
                    }
                }
            }
        }
        Err(e) => {
            warn!("Failed to parse column definitions: {}", e);
            // Don't fail - just skip boolean conversion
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
        vm.compile_and_run_raw_program(define_script).map_err(|e| {
            ExecutionError::RuntimeError(format!("Failed to register variables: {}", e))
        })?;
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
            ctx.steel_get_column(&table, &column).map_err(|e| {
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
                return Err(ExecutionError::TypeConversionError(format!(
                    "Expected string-convertible type, got {:?}",
                    result
                )));
            }
        };
        strings.push(result_str);
    }

    Ok(Value::Strings(strings))
}
