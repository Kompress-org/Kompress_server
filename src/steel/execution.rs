// src/steel/execution.rs

use std::sync::{Arc, Mutex, OnceLock};

use steel::parser::interner::InternedString;
use steel::rvals::{FromSteelVal, SteelVal};
use steel::steel_vm::engine::Engine;
use steel_decimal::{Precision, ScriptDecimal};
use thiserror::Error;
use tracing::{error, warn};

use super::builtins::functions::{ContextGuard, ScriptLedgerEffects, ScriptValue, SteelContext};
use super::builtins::money::ScriptMoney;
use super::runtime::{RuntimeError, get_fresh_engine};

#[cfg(test)]
use super::builtins::functions::{QuantityLedgerOperation, current_context};

/// What a script returned, one value per top-level expression, and the
/// ledger effects it asked for.
#[derive(Debug)]
pub struct Value {
    pub values: Vec<ScriptValue>,
    pub effects: ScriptLedgerEffects,
}

impl Value {
    pub fn into_values_and_ledger_effects(self) -> (Vec<ScriptValue>, ScriptLedgerEffects) {
        (self.values, self.effects)
    }
}

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("Script execution failed: {0}")]
    RuntimeError(String),
    #[error("Type conversion error: {0}")]
    TypeConversionError(String),
}

impl From<RuntimeError> for ExecutionError {
    fn from(error: RuntimeError) -> Self {
        Self::RuntimeError(error.to_string())
    }
}


pub async fn execute_script(script: String, context: SteelContext) -> Result<Value, ExecutionError> {
    // A fresh, isolated engine with every function (decimal math, column
    // access, variables) registered. It is intentionally not cloned from a
    // cached engine because Steel clones share global state. Steel engines and
    // values exist only inside `spawn_blocking` closures, so the awaiting
    // future holds the script result alone and callers never have to prove a
    // Steel engine `Send` through their own futures.
    tokio::task::spawn_blocking(move || {
        let mut vm = get_fresh_engine()?;
        run_script(&mut vm, script, context)
    })
    .await
    .map_err(|error| {
        ExecutionError::RuntimeError(format!("Steel execution thread failed: {error}"))
    })?
}

/// Runs one script synchronously on `vm` with `context` active.
fn run_script(
    vm: &mut Engine,
    script: String,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let target_money_currency = context.target_money_currency().map(str::to_string);
    let target_money_rounding = context.target_money_rounding();
    let context = Arc::new(context);

    // Expose this request's context to the base-registered functions for
    // the duration of the run. The guard clears it again on drop.
    let _context_guard = ContextGuard::enter(context.clone());

    // A script's `(set-precision n)` stays in the engine: clear it before the
    // run, and round the results with it after.
    vm.call_function_by_name_with_args("clear-precision", Vec::new())
        .and_then(|_| vm.compile_and_run_raw_program(script.clone()))
        .map_err(|error_value| {
            error!("Steel script execution failed: {}", error_value);
            error!("Script was: {}", script);
            error!(
                "Available columns were: {:?}",
                context.available_columns().collect::<Vec<_>>()
            );
            ExecutionError::RuntimeError(error_value.to_string())
        })
        .and_then(|results| {
            let precision = Precision::of(vm)
                .map_err(|error| ExecutionError::RuntimeError(error.to_string()))?;
            let results = results
                .into_iter()
                .map(|result| common::steel::round_result(precision, result))
                .collect::<Result<Vec<_>, _>>()
                .map_err(ExecutionError::RuntimeError)?;
            let ledger_effects = context
                .ledger_effects()
                .map_err(ExecutionError::RuntimeError)?;
            process_results(
                results,
                target_money_currency.as_deref(),
                target_money_rounding,
                ledger_effects,
            )
        })
}

/// Engines are only worth pooling up to the number of scripts that can run at
/// once, which is bounded by the blocking pool, not by request concurrency.
/// Each engine holds a full Steel standard library (~6.6 MB resident).
const MAX_POOLED_ENGINES: usize = 16;

/// Steel's compiler accumulates source and constant-map entries on every run
/// (~0.35 KB), so a pooled engine is retired before that growth is worth
/// noticing. Rebuilding costs ~69 ms, amortised here to ~7 µs per run.
const MAX_RUNS_PER_ENGINE: u32 = 10_000;

/// A pooled engine together with the set of global bindings it had when it was
/// built.
///
/// Scripts are checked against the expanded-AST allow-list before storage. The
/// fingerprint remains a defense in depth against an unexpected compiler or
/// validation bug that lets a script introduce global names.
///
/// Comparing global bindings after each run catches that structurally, without
/// needing to enumerate the forms that can cause it.
struct PooledEngine {
    engine: Engine,
    baseline_globals: Vec<InternedString>,
    runs: u32,
}

impl PooledEngine {
    fn new() -> Result<Self, ExecutionError> {
        let engine = get_fresh_engine()?;
        let baseline_globals = engine.globals().clone();
        Ok(Self {
            engine,
            baseline_globals,
            runs: 0,
        })
    }

    /// True when the last run left no new global bindings behind.
    ///
    /// `globals()` has a fixed length, so this compares contents rather than
    /// length: a `struct` expansion replaces entries in place instead of
    /// growing the vector.
    fn is_uncontaminated(&self) -> bool {
        *self.engine.globals() == self.baseline_globals
    }
}

fn engine_pool() -> &'static Mutex<Vec<PooledEngine>> {
    static ENGINE_POOL: OnceLock<Mutex<Vec<PooledEngine>>> = OnceLock::new();
    ENGINE_POOL.get_or_init(|| Mutex::new(Vec::new()))
}

fn pool_lock<T>(
    pool: &'static Mutex<T>,
) -> Result<std::sync::MutexGuard<'static, T>, ExecutionError> {
    pool.lock()
        .map_err(|_| ExecutionError::RuntimeError("Steel engine pool is poisoned".to_string()))
}

/// Runs a script on an engine from the process-wide pool. Checkout, the run,
/// and the return to the pool all happen on the blocking thread.
pub(crate) async fn execute_script_with_reused_engine(
    script: String,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    if context.missing_money_sum {
        return Ok(Value { values: vec![ScriptValue::Empty], effects: ScriptLedgerEffects::default() });
    }
    tokio::task::spawn_blocking(move || {
        let pool = engine_pool();
        let checked_out = pool_lock(pool)?.pop();
        let mut pooled = match checked_out {
            Some(pooled) => pooled,
            None => PooledEngine::new()?,
        };

        // A panic inside the run unwinds past the return below, so the engine
        // is dropped rather than pooled, which is the conservative choice.
        let result = run_script(&mut pooled.engine, script, context);
        pooled.runs += 1;

        if !pooled.is_uncontaminated() {
            // Dropped, never reused. A failed run is not enough to reach here: the
            // script has to have left a global binding behind.
            warn!(
                "Steel script left new global bindings on the engine; discarding it \
                 instead of returning it to the pool"
            );
        } else if pooled.runs < MAX_RUNS_PER_ENGINE {
            let mut engines = pool_lock(pool)?;
            if engines.len() < MAX_POOLED_ENGINES {
                engines.push(pooled);
            }
        }

        result
    })
    .await
    .map_err(|error| {
        ExecutionError::RuntimeError(format!("Steel execution thread failed: {error}"))
    })?
}

fn process_results(
    results: Vec<SteelVal>,
    target_money_currency: Option<&str>,
    target_money_rounding: common::proto::kompress::table_definition::MoneyRounding,
    ledger_effects: ScriptLedgerEffects,
) -> Result<Value, ExecutionError> {
    let mut values = Vec::new();

    for result in results {
        let value = if matches!(result, SteelVal::Void) {
            ScriptValue::Empty
        } else if let Some(expected_currency) = target_money_currency {
            let money = ScriptMoney::from_steelval(&result).map_err(|_| {
                ExecutionError::TypeConversionError(crate::i18n::text_args(
                    "server-detail-b571edf6858b",
                    &[("v0", format!("{:?}", result))],
                ))
            })?;
            if money.inner().currency().iso_alpha_code != expected_currency {
                return Err(ExecutionError::TypeConversionError(crate::i18n::text_args(
                    "server-detail-46c89c90e1c9",
                    &[
                        ("v0", format!("{}", expected_currency)),
                        ("v1", format!("{}", money.inner().currency().iso_alpha_code)),
                    ],
                )));
            }
            ScriptValue::Money(crate::column_types::money::round_money(
                *money.inner(),
                target_money_rounding,
            ))
        } else if let Ok(decimal) = ScriptDecimal::from_steelval(&result) {
            ScriptValue::Decimal(decimal.get())
        } else if let Ok(money) = ScriptMoney::from_steelval(&result) {
            ScriptValue::Money(*money.inner())
        } else {
            match result {
                SteelVal::StringV(value) => ScriptValue::Text(value.to_string()),
                SteelVal::NumV(value) => {
                    return Err(ExecutionError::TypeConversionError(crate::i18n::text_args(
                        "server-detail-ee0ca680c01b",
                        &[("v0", format!("{:?}", value))],
                    )));
                }
                // steel-decimal leaves whole numbers as Steel integers.
                SteelVal::IntV(value) => ScriptValue::Decimal(value.into()),
                SteelVal::BoolV(value) => ScriptValue::Boolean(value),
                _ => {
                    error!("Unexpected result type: {:?}", result);
                    return Err(ExecutionError::TypeConversionError(crate::i18n::text_args(
                        "server-detail-7bce95ef3a7c",
                        &[("v0", format!("{:?}", result))],
                    )));
                }
            }
        };
        values.push(value);
    }

    Ok(Value {
        values,
        effects: ledger_effects,
    })
}

/// Script values as text, as the tests compare them.
#[cfg(test)]
fn texts(values: Vec<ScriptValue>) -> Vec<String> {
    values
        .into_iter()
        .map(|value| match value {
            ScriptValue::Text(text) => text,
            ScriptValue::Decimal(value) => common::decimal::format_decimal(&value),
            ScriptValue::Boolean(value) => value.to_string(),
            ScriptValue::Money(money) => crate::column_types::money::money_text(&money),
            ScriptValue::Empty => String::new(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::steel::builtins::functions::ScriptValue;
    use crate::steel::sandbox::safety::validate_script_is_read_only;
    use crate::steel::sandbox::whitelist::validate_script_before_storage;
    use rust_decimal::Decimal;
    use std::collections::HashMap;

    fn single_string_result(results: Vec<SteelVal>) -> String {
        match results.as_slice() {
            [SteelVal::StringV(value)] => value.to_string(),
            [value] => common::decimal::format_decimal(
                &ScriptDecimal::from_steelval(value).unwrap().get(),
            ),
            other => panic!("expected one result, got {:?}", other),
        }
    }

    fn dummy_context(row_data: HashMap<String, String>) -> Arc<SteelContext> {
        let present_variables = row_data.keys().cloned().collect();
        let column_values = row_data
            .into_iter()
            .map(|(column, value)| {
                (
                    ("test_table".to_string(), column.clone()),
                    if matches!(column.as_str(), "left" | "right") {
                        ScriptValue::Decimal(common::decimal::parse_decimal_exact(&value).unwrap())
                    } else {
                        ScriptValue::Text(value)
                    },
                )
            })
            .collect();
        Arc::new(SteelContext::new(
            column_values,
            HashMap::new(),
            present_variables,
            None,
        ))
    }

    fn context_string(context: &SteelContext, column: &str) -> String {
        match context
            .steel_get_column("test_table", column)
            .expect("test column should exist")
        {
            SteelVal::StringV(value) => value.to_string(),
            other => panic!("expected string context value, got {:?}", other),
        }
    }

    #[test]
    fn decimal_math_runs_on_a_bare_engine() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let result = vm
            .compile_and_run_raw_program(
                r#"(decimal-add (decimal "1.5") (decimal "2.5"))"#.to_string(),
            )
            .expect("decimal math should run with no request context");
        // The exact formatting isn't the point - the engine simply has the
        // math functions available without any per-request registration.
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn typed_decimal_results_write_canonical_text() {
        use steel::rvals::IntoSteelVal;
        let decimal = ScriptDecimal::new(Decimal::new(350, 2));
        let result = process_results(
            vec![decimal.into_steelval().unwrap(), SteelVal::StringV("2".into()), SteelVal::BoolV(true)],
            None,
            common::proto::kompress::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        ).unwrap();
        assert_eq!(texts(result.values), vec!["3.50", "2", "true"]);
    }

    #[test]
    fn native_float_results_are_rejected() {
        let error = process_results(
            vec![SteelVal::NumV(0.1_f64 + 0.2_f64)],
            None,
            common::proto::kompress::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        )
        .expect_err("native floating-point results must never reach storage");

        assert!(matches!(error, ExecutionError::TypeConversionError(_)));
        assert!(error.to_string().contains("Floating-point script result"));
    }

    #[test]
    fn money_math_runs_through_explicit_functions() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let results = vm
            .compile_and_run_raw_program(
                r#"(money-mul (money-add (money-new "EUR" 10) (money-new "EUR" (decimal "2.5"))) 2)"#.to_string(),
            )
            .expect("money math should execute");

        let result = process_results(
            results,
            Some("EUR"),
            common::proto::kompress::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        )
        .unwrap();
        assert!(result.effects.is_empty());
        assert_eq!(texts(result.values), vec!["25.00".to_string()]);
    }

    #[test]
    fn decimal_math_cannot_consume_money() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        assert!(
            vm.compile_and_run_raw_program(
                r#"(decimal-add (money-new "EUR" 10) 1)"#.to_string(),
            )
            .is_err()
        );
    }

    #[test]
    fn money_amount_can_feed_decimal_arithmetic() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let results = vm
            .compile_and_run_raw_program(
                r#"(decimal-add (money-amount (money-new "EUR" 10) "EUR") (decimal "2.5"))"#.to_string(),
            )
            .expect("money amount should feed decimal arithmetic");

        assert_eq!(single_string_result(results), "12.5");
    }

    #[tokio::test]
    async fn context_functions_are_scoped_to_the_active_context() {
        let mut vm = get_fresh_engine().expect("engine should initialize");

        assert!(
            vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "amount")"#)
                .is_err(),
            "steel_get_column must fail when no request context is active"
        );

        {
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([(
                "amount".to_string(),
                "42".to_string(),
            )])));

            assert_eq!(
                single_string_result(
                    vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "amount")"#)
                        .expect("steel_get_column should read the active context")
                ),
                "42"
            );
            assert_eq!(
                single_string_result(
                    vm.compile_and_run_raw_program(r#"(if (has-var? "amount") "yes" "no")"#)
                        .expect("has-var? should see the active context")
                ),
                "yes"
            );
            assert_eq!(
                single_string_result(
                    vm.compile_and_run_raw_program(r#"(if (has-var? "missing") "yes" "no")"#)
                        .expect("has-var? should run for an absent key")
                ),
                "no"
            );
            assert!(
                vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "undeclared")"#)
                    .is_err(),
                "the VM must not load a column that is absent from its prepared snapshot"
            );
        }

        assert!(
            vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "amount")"#)
                .is_err(),
            "request context must not survive past its guard"
        );
    }

    #[tokio::test]
    async fn steel_get_column_uses_prepared_row_data_for_current_table() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let _guard = ContextGuard::enter(dummy_context(HashMap::from([
            ("amount".to_string(), "42".to_string()),
            ("label".to_string(), "#true".to_string()),
        ])));

        assert_eq!(
            single_string_result(
                vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "amount")"#)
                    .expect("current-table access should read prepared row data")
            ),
            "42"
        );
        assert_eq!(
            single_string_result(
                vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "label")"#)
                    .expect("prepared text values should be returned unchanged")
            ),
            "#true"
        );
    }

    #[tokio::test]
    async fn sequential_requests_do_not_leak_between_engines() {
        let mut first = get_fresh_engine().expect("engine should initialize");
        {
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([(
                "value".to_string(),
                "first".to_string(),
            )])));
            assert_eq!(
                single_string_result(
                    first
                        .compile_and_run_raw_program(r#"(steel_get_column "test_table" "value")"#)
                        .expect("first request should read its own context")
                ),
                "first"
            );
        }

        let mut second = get_fresh_engine().expect("engine should initialize");
        {
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([(
                "value".to_string(),
                "second".to_string(),
            )])));
            assert_eq!(
                single_string_result(
                    second
                        .compile_and_run_raw_program(r#"(steel_get_column "test_table" "value")"#)
                        .expect("second request should read its own context")
                ),
                "second"
            );
        }
    }

    #[tokio::test]
    async fn reused_engine_reads_only_the_active_request_context() {
        let script = r#"(steel_get_column "test_table" "value")"#;
        let context = |value: &str| {
            SteelContext::new(
                HashMap::from([(
                    ("test_table".to_string(), "value".to_string()),
                    ScriptValue::Text(value.to_string()),
                )]),
                HashMap::new(),
                HashMap::from([("value".to_string(), ())])
                    .into_keys()
                    .collect(),
                None,
            )
        };

        for expected in ["first", "second"] {
            let result =
                execute_script_with_reused_engine(script.to_string(), context(expected))
                    .await
                    .expect("reused engine should execute");
            let (values, effects) = result.into_values_and_ledger_effects();
            assert_eq!(texts(values), vec![expected.to_string()]);
            assert!(effects.is_empty());
        }
    }

    #[test]
    fn a_script_that_rebinds_a_native_is_rejected_before_storage() {
        let poison = "(struct steel_get_column (a))";
        validate_script_is_read_only(poison)
            .expect("struct passes the read-only validator, which is why the guard is needed");
        validate_script_before_storage(poison)
            .expect_err("unsafe scripts must never enter the trusted script store");
    }

    #[tokio::test]
    async fn read_only_decimal_scripts_are_scoped_between_engines() {
        let mut first = get_fresh_engine().expect("engine should initialize");
        let first_result = {
            validate_script_is_read_only(
                r#"(decimal-add (steel_get_column "test_table" "left") (steel_get_column "test_table" "right"))"#,
            )
            .expect("normal decimal script should be accepted");
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([
                ("left".to_string(), "1".to_string()),
                ("right".to_string(), "2".to_string()),
            ])));

            single_string_result(
                first
                    .compile_and_run_raw_program(
                        r#"(decimal-add (steel_get_column "test_table" "left") (steel_get_column "test_table" "right"))"#,
                    )
                    .expect("first read-only script should run"),
            )
        };

        let mut second = get_fresh_engine().expect("engine should initialize");
        let second_result = {
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([
                ("left".to_string(), "10".to_string()),
                ("right".to_string(), "20".to_string()),
            ])));

            single_string_result(
                second
                    .compile_and_run_raw_program(
                        r#"(decimal-add (steel_get_column "test_table" "left") (steel_get_column "test_table" "right"))"#,
                    )
                    .expect("second read-only script should run"),
            )
        };

        assert_ne!(
            first_result, second_result,
            "read-only scripts must read only the active request context"
        );
    }

    #[test]
    fn storage_validation_rejects_define() {
        let error = validate_script_before_storage(r#"(define leaked "value")"#)
            .expect_err("define must be rejected before storage");

        assert!(error.to_string().contains("Unsafe Steel script rejected"));
    }

    #[tokio::test]
    async fn quantity_subtract_records_server_effect() {
        let result = execute_script(
            r#"(quantity-subtract "product" "stock" 5)"#.to_string(),
            SteelContext::default(),
        )
        .await
        .unwrap();
        let (values, effects) = result.into_values_and_ledger_effects();

        assert_eq!(texts(values), vec!["5"]);
        assert_eq!(effects.quantity.len(), 1);
        assert_eq!(
            effects.quantity[0].operation,
            QuantityLedgerOperation::Subtract
        );
        assert_eq!(effects.quantity[0].target_link.as_deref(), Some("product"));
        assert_eq!(effects.quantity[0].target_column, "stock");
        assert_eq!(
            effects.quantity[0].amount,
            crate::steel::builtins::functions::ScriptLedgerAmount::Quantity(Decimal::from(5))
        );
        assert!(effects.boolean.is_empty());
    }

    #[tokio::test]
    async fn context_guard_restores_previous_context() {
        assert!(current_context().is_err(), "no context active initially");

        let outer = ContextGuard::enter(dummy_context(HashMap::from([(
            "value".to_string(),
            "outer".to_string(),
        )])));
        assert_eq!(
            context_string(&current_context().unwrap(), "value"),
            "outer"
        );

        {
            let _inner = ContextGuard::enter(dummy_context(HashMap::from([(
                "value".to_string(),
                "inner".to_string(),
            )])));
            assert_eq!(
                context_string(&current_context().unwrap(), "value"),
                "inner"
            );
        }

        // Inner guard dropped -> the outer context is restored, not cleared.
        assert_eq!(
            context_string(&current_context().unwrap(), "value"),
            "outer"
        );

        drop(outer);
        assert!(
            current_context().is_err(),
            "context must be cleared once the outermost guard drops"
        );
    }
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    use crate::steel::sandbox::safety::validate_script_is_read_only;

    fn run(vm: &mut Engine, src: &str) -> Result<Vec<SteelVal>, String> {
        vm.compile_and_run_raw_program(src.to_string())
            .map_err(|e| e.to_string())
    }

    #[test]
    fn precision_set_by_one_run_does_not_reach_the_next_on_the_same_engine() {
        validate_script_is_read_only(r#"(set-precision 2)"#)
            .expect("precision control is allowed inside a single script");
        let script = |source: &str| source.to_string();

        let mut vm = get_fresh_engine().expect("engine");
        let first = run_script(
            &mut vm,
            script("(begin (set-precision 2) (decimal-div 10 3))"),
            SteelContext::default(),
        )
        .expect("first run");
        assert_eq!(texts(first.values), vec!["3.33"]);

        let second = run_script(&mut vm, script("(decimal-div 10 3)"), SteelContext::default())
            .expect("second run");
        assert_ne!(
            texts(second.values),
            vec!["3.33"],
            "the first run's precision must not round the second run"
        );
    }

    #[test]
    fn define_on_one_engine_is_not_visible_to_the_next_engine() {
        let mut poisoner = get_fresh_engine().expect("engine (poisoner)");
        run(&mut poisoner, "(define poison_marker 12345)").expect("define should run");

        let mut victim = get_fresh_engine().expect("engine (victim)");
        assert!(
            run(&mut victim, "poison_marker").is_err(),
            "user-defined globals must not leak into later engines"
        );
    }

    fn pooled(script: &str) -> Result<Vec<String>, ExecutionError> {
        let script = script.to_string();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime
            .block_on(execute_script_with_reused_engine(
                script,
                SteelContext::default(),
            ))
            .map(|value| texts(value.values))
    }

    #[test]
    fn pooled_engine_left_with_new_globals_is_not_reused() {
        // Stored scripts cannot define globals; this simulates a validation gap.
        pooled(r#"(begin (define pool_poison_marker 12345) "defined")"#)
            .expect("define should run");
        for _ in 0..MAX_POOLED_ENGINES + 1 {
            assert!(
                pooled("pool_poison_marker").is_err(),
                "a contaminated engine must never return to the pool"
            );
        }
    }

    #[test]
    fn a_failed_pooled_run_does_not_break_the_next_one() {
        assert!(pooled("(undefined-function 1)").is_err());
        assert_eq!(
            pooled(r#"(decimal-add 1 2)"#).expect("next run"),
            vec!["3".to_string()]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_pooled_runs_return_their_own_results_and_bound_the_pool() {
        let runs = (0..64)
            .map(|index| {
                let context = SteelContext::new(
                    std::collections::HashMap::from([(
                        ("test_table".to_string(), "value".to_string()),
                        crate::steel::builtins::functions::ScriptValue::Decimal(rust_decimal::Decimal::from(index)),
                    )]),
                    std::collections::HashMap::new(),
                    std::collections::HashSet::new(),
                    None,
                );
                tokio::spawn(async move {
                    let value = execute_script_with_reused_engine(
                        r#"(decimal-add (steel_get_column "test_table" "value") 1000)"#.to_string(),
                        context,
                    )
                    .await
                    .expect("pooled run");
                    (index, texts(value.values))
                })
            })
            .collect::<Vec<_>>();
        for run in runs {
            let (index, values) = run.await.expect("task");
            assert_eq!(values, vec![(index + 1000).to_string()]);
        }
        assert!(engine_pool().lock().expect("pool").len() <= MAX_POOLED_ENGINES);
    }

    /// The futures callers await hold only the script result, never a Steel
    /// engine, so they stay cheap to prove `Send` from any depth.
    #[allow(dead_code)]
    fn execution_futures_are_send() {
        fn assert_send<T: Send>(_: &T) {}
        assert_send(&execute_script(
            String::new(),
            SteelContext::default(),
        ));
        assert_send(&execute_script_with_reused_engine(
            String::new(),
            SteelContext::default(),
        ));
    }

    #[test]
    fn money_script_rounding_is_selected_at_the_target_boundary() {
        use common::proto::kompress::table_definition::MoneyRounding;
        let mut vm = get_fresh_engine().unwrap();
        let script = r#"(money-div (money-new "EUR" (decimal "0.03")) (decimal "2.0000000000000000000000000001"))"#;
        let results = vm.compile_and_run_raw_program(script.to_string()).unwrap();
        assert_eq!(
            texts(process_results(
                results,
                Some("EUR"),
                MoneyRounding::None,
                ScriptLedgerEffects::default()
            )
            .unwrap().values),
            vec!["0.015".to_string()]
        );
        let results = vm.compile_and_run_raw_program(script.to_string()).unwrap();
        let rounded = process_results(
            results,
            Some("EUR"),
            MoneyRounding::HalfUp,
            ScriptLedgerEffects::default(),
        )
        .unwrap();
        assert_eq!(
            texts(rounded.values),
            vec!["0.02".to_string()]
        );
        let results = vm
            .compile_and_run_raw_program(
                r#"(money-mul (money-div (money-new "EUR" 10) 3) 3)"#.to_string(),
            )
            .unwrap();
        let exact = process_results(
            results,
            Some("EUR"),
            MoneyRounding::None,
            ScriptLedgerEffects::default(),
        )
        .unwrap();
        assert_eq!(
            texts(exact.values),
            vec!["10.00".to_string()]
        );
    }
    #[test]
    fn derived_presence_empty_money_result_reaches_final_validation() {
        let result = process_results(
            vec![SteelVal::Void], Some("EUR"),
            common::proto::kompress::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        ).unwrap();
        assert!(matches!(result.values.as_slice(), [ScriptValue::Empty]));
    }

}
