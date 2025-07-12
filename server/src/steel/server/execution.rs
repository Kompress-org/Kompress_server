// src/steel/server/execution.rs
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel::rvals::SteelVal;
use super::functions::{SteelContext, convert_row_data_for_steel};
use steel_decimal::registry::FunctionRegistry;
use sqlx::PgPool;
use std::sync::Arc;
use std::collections::HashMap;
use thiserror::Error;

#[derive(Debug)]
pub enum Value {
    Strings(Vec<String>),
    Numbers(Vec<i64>),
    Mixed(Vec<SteelVal>),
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

/// Create a SteelContext with boolean conversion applied to row data
pub async fn create_steel_context_with_boolean_conversion(
    current_table: String,
    schema_id: i64,
    schema_name: String,
    mut row_data: HashMap<String, String>,
    db_pool: Arc<PgPool>,
) -> Result<SteelContext, ExecutionError> {
    // Convert boolean values in row_data to Steel format
    convert_row_data_for_steel(&db_pool, schema_id, &current_table, &mut row_data)
        .await
        .map_err(|e| ExecutionError::RuntimeError(format!("Failed to convert row data: {}", e)))?;

    Ok(SteelContext {
        current_table,
        schema_id,
        schema_name,
        row_data,
        db_pool,
    })
}

/// Execute script with proper boolean handling
pub async fn execute_script_with_boolean_support(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    
    // Create context with boolean conversion
    let context = create_steel_context_with_boolean_conversion(
        current_table,
        schema_id,
        schema_name,
        row_data,
        db_pool.clone(),
    ).await?;
    
    let context = Arc::new(context);

    // Register existing Steel functions
    register_steel_functions(&mut vm, context.clone());

    // Register all decimal math functions using the steel_decimal crate
    register_decimal_math_functions(&mut vm);

    // Register variables from the context with the Steel VM
    // The row_data now contains Steel-formatted boolean values
    FunctionRegistry::register_variables(&mut vm, context.row_data.clone());

    // Execute script and process results
    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    // Convert results to target type
    match target_type {
        "STRINGS" => process_string_results(results),
        _ => Err(ExecutionError::UnsupportedType(target_type.into()))
    }
}

/// Original execute_script function (kept for backward compatibility)
/// Note: This doesn't include boolean conversion - use execute_script_with_boolean_support for new code
pub fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    let context = Arc::new(context);

    // Register existing Steel functions
    register_steel_functions(&mut vm, context.clone());

    // Register all decimal math functions using the steel_decimal crate
    register_decimal_math_functions(&mut vm);

    // IMPORTANT: Register variables from the context with the Steel VM
    // This makes the get-var function available with the actual variable values
    FunctionRegistry::register_variables(&mut vm, context.row_data.clone());

    // Execute script and process results
    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    // Convert results to target type
    match target_type {
        "STRINGS" => process_string_results(results),
        _ => Err(ExecutionError::UnsupportedType(target_type.into()))
    }
}

fn register_steel_functions(vm: &mut Engine, context: Arc<SteelContext>) {
    // Register steel_get_column with row context
    vm.register_fn("steel_get_column", {
        let ctx = context.clone();
        move |table: String, column: String| {
            ctx.steel_get_column(&table, &column)
                .map_err(|e| e.to_string())
        }
    });

    // Register steel_get_column_with_index
    vm.register_fn("steel_get_column_with_index", {
        let ctx = context.clone();
        move |table: String, index: i64, column: String| {
            ctx.steel_get_column_with_index(&table, index, &column)
                .map_err(|e| e.to_string())
        }
    });

    // SQL query registration
    vm.register_fn("steel_query_sql", {
        let ctx = context.clone();
        move |query: String| {
            ctx.steel_query_sql(&query)
                .map_err(|e| e.to_string())
        }
    });
}

fn register_decimal_math_functions(vm: &mut Engine) {
    // Use the steel_decimal crate's FunctionRegistry to register all functions
    FunctionRegistry::register_all(vm);
}

fn process_string_results(results: Vec<SteelVal>) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();
    for result in results {
        match result {
            SteelVal::StringV(s) => strings.push(s.to_string()),
            SteelVal::NumV(n) => strings.push(n.to_string()),
            SteelVal::IntV(i) => strings.push(i.to_string()),
            SteelVal::BoolV(b) => strings.push(b.to_string()),
            _ => {
                return Err(ExecutionError::TypeConversionError(
                    format!("Expected string-convertible type, got {:?}", result)
                ));
            }
        }
    }
    Ok(Value::Strings(strings))
}
