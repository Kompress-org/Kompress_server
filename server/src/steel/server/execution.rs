// src/steel/server/execution.rs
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
    Strings(Vec<String>),
    Numbers(Vec<i64>),
    Mixed(Vec<SteelVal>),
}

pub fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Option<Arc<PgPool>>,
    current_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    let handle = Handle::current();

    // Clone data for closures
    let data = current_data.clone();
    
    // Register steel_get_column (current table access)
    vm.register_fn("steel_get_column", move |column: String| {
        data.get(&column)
            .map(|s| SteelVal::StringV(s.clone().into()))
            .ok_or_else(|| SteelVal::StringV(format!("Column {} not found", column).into()))
    });

    // Register steel_get_column_with_index (related table indexed access)
    let indexed_data = current_data.clone();
    vm.register_fn("steel_get_column_with_index", 
        move |table: String, index: i64, column: String| {
            let key = format!("{}.{}", table, column);
            indexed_data.get(&key)
                .and_then(|s| s.split(',').nth(index as usize))
                .map(|v| SteelVal::StringV(v.trim().to_string().into()))
                .ok_or_else(|| SteelVal::StringV(
                    format!("Index {} not found for {}.{}", index, table, column).into()
                ))
        });

    // Register SQL function if pool exists
    if let Some(pool) = db_pool {
        let pool_clone = pool.clone();
        vm.register_fn("steel_query_sql", move |query: String| {
            let pool = pool_clone.clone();
            let handle = handle.clone();
            
            handle.block_on(async move {
                sqlx::query_scalar::<_, i64>(&query)
                    .fetch_one(&*pool)
                    .await
                    .map(|v| SteelVal::IntV(v as isize))
                    .map_err(|e| SteelVal::StringV(format!("SQL error: {}", e).into()))
            })
        });
    }

    // Execute all expressions in script
    let results = vm.compile_and_run_raw_program(script)
        .map_err(|e| ExecutionError::RuntimeError(e.to_string()))?;

    // Process results based on target type
    match target_type {
        "STRINGS" => {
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
        },
        _ => Err(ExecutionError::UnsupportedType(target_type.to_string())),
    }
}
