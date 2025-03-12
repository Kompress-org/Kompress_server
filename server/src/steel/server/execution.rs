// src/steel/server/execution.rs
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel::rvals::SteelVal;
use thiserror::Error;
use sqlx::PgPool;
use std::sync::Arc;
use std::collections::HashMap;
use tokio::runtime::Handle;

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("Script execution failed: {0}")]
    RuntimeError(String),
    #[error("Type conversion error: {0}")]
    TypeConversionError(String),
    #[error("Unsupported target type: {0}")]
    UnsupportedType(String),
}

#[derive(Debug)]
pub enum Value {
    String(String),
}

pub fn execute_script(
    script: String,
    target_type: &str,
    current_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();

    let data = current_data.clone();
    vm.register_fn("get_current_column", move |column: String| {
        data.get(&column)
            .map(|s| SteelVal::StringV(s.clone().into()))
            .ok_or_else(|| SteelVal::StringV(format!("Column {} not found", column).into()))
    });

    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    let last_result = results.last()
        .ok_or_else(|| ExecutionError::TypeConversionError("Script returned no values".to_string()))?;

    match target_type {
        "STRING" => {
            if let SteelVal::StringV(s) = last_result {
                Ok(Value::String(s.to_string()))
            } else {
                Err(ExecutionError::TypeConversionError(
                    format!("Expected string, got {:?}", last_result)
                ))
            }
        }
        _ => Err(ExecutionError::UnsupportedType(target_type.to_string())),
    }
}

pub fn execute_script_with_sql(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    current_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    let handle = Handle::current();

    let data = current_data.clone();
    vm.register_fn("get_current_column", move |column: String| {
        data.get(&column)
            .map(|s| SteelVal::StringV(s.clone().into()))
            .ok_or_else(|| SteelVal::StringV(format!("Column {} not found", column).into()))
    });

    let pool = db_pool.clone();
    vm.register_fn("query_sql_from_steel", move |query: String| {
        let pool = pool.clone();
        let query = query.clone();
        let handle = handle.clone();

        handle.block_on(async move {
            sqlx::query_scalar::<_, i64>(&query)
                .fetch_one(&*pool)
                .await
                .map(|v| SteelVal::IntV(v as isize))
                .map_err(|e| SteelVal::StringV(format!("SQL error: {}", e).into()))
        })
    });

    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    let last_result = results.last()
        .ok_or_else(|| ExecutionError::TypeConversionError("Script returned no values".to_string()))?;

    match target_type {
        "STRING" => {
            if let SteelVal::StringV(s) = last_result {
                Ok(Value::String(s.to_string()))
            } else {
                Err(ExecutionError::TypeConversionError(
                    format!("Expected string, got {:?}", last_result)
                ))
            }
        }
        _ => Err(ExecutionError::UnsupportedType(target_type.to_string())),
    }
}
