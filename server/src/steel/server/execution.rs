// src/steel/server/execution.rs
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel::rvals::SteelVal;
use super::functions::{SteelContext, FunctionError};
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

pub fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    context: SteelContext, // Contains row_data, profile_id, etc.
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    let context = Arc::new(context);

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

    // Execute script and process results
    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    // Convert results to target type
    match target_type {
        "STRINGS" => process_string_results(results),
        _ => Err(ExecutionError::UnsupportedType(target_type.into()))
    }
}

fn process_string_results(results: Vec<SteelVal>) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();
    for result in results {
        if let SteelVal::StringV(s) = result {
            strings.push(s.to_string());
        } else {
            return Err(ExecutionError::TypeConversionError(
                format!("Expected string, got {:?}", result)
            ));
        }
    }
    Ok(Value::Strings(strings))
}
