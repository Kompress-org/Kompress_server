// Updated src/steel/server/execution.rs
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel::rvals::SteelVal;
use super::functions::SteelContext;
use super::decimal_math::*;
use sqlx::PgPool;
use std::sync::Arc;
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
    _db_pool: Arc<PgPool>, // Passed to the SteelContext
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let mut vm = Engine::new();
    let context = Arc::new(context);

    // Register existing Steel functions
    register_steel_functions(&mut vm, context.clone());
    
    // Register all decimal math functions
    register_decimal_math_functions(&mut vm);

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
    // Basic arithmetic operations
    vm.register_fn("decimal-add", decimal_add);
    vm.register_fn("decimal-sub", decimal_sub);
    vm.register_fn("decimal-mul", decimal_mul);
    vm.register_fn("decimal-div", decimal_div);

    // Advanced mathematical functions
    vm.register_fn("decimal-pow", decimal_pow);
    vm.register_fn("decimal-sqrt", decimal_sqrt);
    vm.register_fn("decimal-ln", decimal_ln);
    vm.register_fn("decimal-log10", decimal_log10);
    vm.register_fn("decimal-exp", decimal_exp);

    // Trigonometric functions
    vm.register_fn("decimal-sin", decimal_sin);
    vm.register_fn("decimal-cos", decimal_cos);
    vm.register_fn("decimal-tan", decimal_tan);

    // Comparison functions
    vm.register_fn("decimal-gt", decimal_gt);
    vm.register_fn("decimal-lt", decimal_lt);
    vm.register_fn("decimal-eq", decimal_eq);

    // Utility functions
    vm.register_fn("decimal-abs", decimal_abs);
    vm.register_fn("decimal-round", decimal_round);
    vm.register_fn("decimal-min", decimal_min);
    vm.register_fn("decimal-max", decimal_max);

    // Additional convenience functions
    vm.register_fn("decimal-zero", || "0".to_string());
    vm.register_fn("decimal-one", || "1".to_string());
    vm.register_fn("decimal-pi", || "3.1415926535897932384626433833".to_string());
    vm.register_fn("decimal-e", || "2.7182818284590452353602874714".to_string());

    // Type conversion helpers
    vm.register_fn("to-decimal", |s: String| -> Result<String, String> {
        use rust_decimal::prelude::*;
        use std::str::FromStr;
        
        Decimal::from_str(&s)
            .map(|d| d.to_string())
            .map_err(|e| format!("Invalid decimal: {}", e))
    });

    // Financial functions
    vm.register_fn("decimal-percentage", |amount: String, percentage: String| -> Result<String, String> {
        use rust_decimal::prelude::*;
        use std::str::FromStr;
        
        let amount_dec = Decimal::from_str(&amount)
            .map_err(|e| format!("Invalid amount: {}", e))?;
        let percentage_dec = Decimal::from_str(&percentage)
            .map_err(|e| format!("Invalid percentage: {}", e))?;
        let hundred = Decimal::from(100);
        
        Ok((amount_dec * percentage_dec / hundred).to_string())
    });

    vm.register_fn("decimal-compound", |principal: String, rate: String, time: String| -> Result<String, String> {
        use rust_decimal::prelude::*;
        use rust_decimal::MathematicalOps;
        use std::str::FromStr;
        
        let principal_dec = Decimal::from_str(&principal)
            .map_err(|e| format!("Invalid principal: {}", e))?;
        let rate_dec = Decimal::from_str(&rate)
            .map_err(|e| format!("Invalid rate: {}", e))?;
        let time_dec = Decimal::from_str(&time)
            .map_err(|e| format!("Invalid time: {}", e))?;
        
        let one = Decimal::ONE;
        let compound_factor = (one + rate_dec).checked_powd(time_dec)
            .ok_or("Compound calculation overflow")?;
        
        Ok((principal_dec * compound_factor).to_string())
    });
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
