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
use tracing::{debug, error};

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
    println!("=== CREATING STEEL CONTEXT ===");
    println!("Table: {}, Schema: {}", current_table, schema_name);
    println!("Row data BEFORE boolean conversion: {:?}", row_data);

    // Convert boolean values in row_data to Steel format
    convert_row_data_for_steel(&db_pool, schema_id, &current_table, &mut row_data)
        .await
        .map_err(|e| {
            error!("Failed to convert row data for Steel: {}", e);
            ExecutionError::RuntimeError(format!("Failed to convert row data: {}", e))
        })?;

    println!("Row data AFTER boolean conversion: {:?}", row_data);
    println!("=== END CREATING STEEL CONTEXT ===");

    Ok(SteelContext {
        current_table,
        schema_id,
        schema_name,
        row_data,
        db_pool,
    })
}

/// Execute script with proper boolean handling
pub async fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    eprintln!("🚨🚨🚨 EXECUTE_SCRIPT CALLED 🚨🚨🚨");
    eprintln!("Script: '{}'", script);
    eprintln!("Table: {}, Target type: {}", current_table, target_type);
    eprintln!("Input row_data: {:?}", row_data);
    eprintln!("🚨🚨🚨 END EXECUTE_SCRIPT ENTRY 🚨🚨🚨");
    
    println!("=== STEEL SCRIPT EXECUTION START ===");
    println!("Script: '{}'", script);
    println!("Table: {}, Target type: {}", current_table, target_type);
    println!("Input row_data: {:?}", row_data);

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
    println!("=== REGISTERING STEEL VARIABLES ===");

    // Manual variable registration using Steel's define mechanism
    let mut define_script = String::new();

    println!("Variables being registered with Steel VM:");
    for (key, value) in &context.row_data {
        println!("  STEEL[{}] = '{}'", key, value);
        // Register both @ prefixed and bare variable names
        define_script.push_str(&format!("(define {} \"{}\")\n", key, value));
        define_script.push_str(&format!("(define @{} \"{}\")\n", key, value));
    }
    println!("Steel script to execute: {}", script);
    println!("=== END REGISTERING STEEL VARIABLES ===");

    if !define_script.is_empty() {
        println!("Define script: {}", define_script);
        vm.compile_and_run_raw_program(define_script)
            .map_err(|e| ExecutionError::RuntimeError(format!("Failed to register variables: {}", e)))?;
        println!("Variables defined successfully");
    }

    // Also try the original method as backup
    FunctionRegistry::register_variables(&mut vm, context.row_data.clone());

    // Execute script and process results
    println!("Compiling and running Steel script: {}", script);
    let results = vm.compile_and_run_raw_program(script.clone())
        .map_err(|e| {
            error!("Steel script execution failed: {}", e);
            error!("Script was: {}", script);
            error!("Available variables were: {:?}", context.row_data);
            ExecutionError::RuntimeError(e.to_string())
        })?;

    println!("Script execution returned {} results", results.len());
    for (i, result) in results.iter().enumerate() {
        println!("Result[{}]: {:?}", i, result);
    }

    // Convert results to target type
    match target_type {
        "STRINGS" => {
            let result = process_string_results(results);
            println!("Final processed result: {:?}", result);
            println!("=== STEEL SCRIPT EXECUTION END ===");
            result
        },
        _ => Err(ExecutionError::UnsupportedType(target_type.into()))
    }
}

fn register_steel_functions(vm: &mut Engine, context: Arc<SteelContext>) {
    debug!("Registering Steel functions with context");

    // Register steel_get_column with row context
    vm.register_fn("steel_get_column", {
        let ctx = context.clone();
        move |table: String, column: String| {
            debug!("steel_get_column called with table: '{}', column: '{}'", table, column);
            ctx.steel_get_column(&table, &column)
                .map_err(|e| {
                    error!("steel_get_column failed: {:?}", e);
                    e.to_string()
                })
        }
    });

    // Register steel_get_column_with_index
    vm.register_fn("steel_get_column_with_index", {
        let ctx = context.clone();
        move |table: String, index: i64, column: String| {
            debug!("steel_get_column_with_index called with table: '{}', index: {}, column: '{}'", table, index, column);
            ctx.steel_get_column_with_index(&table, index, &column)
                .map_err(|e| {
                    error!("steel_get_column_with_index failed: {:?}", e);
                    e.to_string()
                })
        }
    });

    // SQL query registration
    vm.register_fn("steel_query_sql", {
        let ctx = context.clone();
        move |query: String| {
            debug!("steel_query_sql called with query: '{}'", query);
            ctx.steel_query_sql(&query)
                .map_err(|e| {
                    error!("steel_query_sql failed: {:?}", e);
                    e.to_string()
                })
        }
    });
}

fn register_decimal_math_functions(vm: &mut Engine) {
    debug!("Registering decimal math functions");
    // Use the steel_decimal crate's FunctionRegistry to register all functions
    FunctionRegistry::register_all(vm);
}

fn process_string_results(results: Vec<SteelVal>) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();
    for result in results {
        match result {
            SteelVal::StringV(s) => {
                let result_str = s.to_string();
                println!("Processing string result: '{}'", result_str);
                strings.push(result_str);
            },
            SteelVal::NumV(n) => {
                let result_str = n.to_string();
                println!("Processing number result: '{}'", result_str);
                strings.push(result_str);
            },
            SteelVal::IntV(i) => {
                let result_str = i.to_string();
                println!("Processing integer result: '{}'", result_str);
                strings.push(result_str);
            },
            SteelVal::BoolV(b) => {
                let result_str = b.to_string();
                println!("Processing boolean result: '{}'", result_str);
                strings.push(result_str);
            },
            _ => {
                error!("Unexpected result type: {:?}", result);
                return Err(ExecutionError::TypeConversionError(
                    format!("Expected string-convertible type, got {:?}", result)
                ));
            }
        }
    }

    println!("Final processed strings: {:?}", strings);
    Ok(Value::Strings(strings))
}
