// src/steel/execution.rs

use std::sync::{Arc, Mutex, OnceLock};

use steel::parser::interner::InternedString;
use steel::rvals::{FromSteelVal, SteelVal};
use steel::steel_vm::engine::Engine;
use steel_decimal::set_execution_precision;
use thiserror::Error;
use tracing::{error, warn};

use super::builtins::functions::{ContextGuard, ScriptLedgerEffects, SteelContext};
use super::builtins::money::ScriptMoney;
use super::runtime::{RuntimeError, get_fresh_engine};
use crate::column_types::money::money_text;

#[cfg(test)]
use super::builtins::functions::{QuantityLedgerOperation, current_context};

#[derive(Debug)]
pub enum Value {
    Strings(Vec<String>),
    StringsWithLedgerEffects {
        values: Vec<String>,
        effects: ScriptLedgerEffects,
    },
}

impl Value {
    pub fn into_strings_and_ledger_effects(self) -> (Vec<String>, ScriptLedgerEffects) {
        match self {
            Self::Strings(values) => (values, ScriptLedgerEffects::default()),
            Self::StringsWithLedgerEffects { values, effects } => (values, effects),
        }
    }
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

impl From<RuntimeError> for ExecutionError {
    fn from(error: RuntimeError) -> Self {
        Self::RuntimeError(error.to_string())
    }
}

/// Clears steel-decimal's thread-local precision for one script run.
///
/// Table scripts may call `(set-precision ...)`, and that setting lives in a
/// thread-local owned by steel-decimal. Clear it before and after execution so a
/// worker thread never carries decimal rounding policy between requests.
struct PrecisionGuard;

impl PrecisionGuard {
    fn enter() -> Self {
        set_execution_precision(None);
        Self
    }
}

impl Drop for PrecisionGuard {
    fn drop(&mut self) {
        set_execution_precision(None);
    }
}

pub async fn execute_script(
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let target_type = target_type.to_string();
    // A fresh, isolated engine with every function (decimal math, column
    // access, variables) registered. It is intentionally not cloned from a
    // cached engine because Steel clones share global state. Steel engines and
    // values exist only inside `spawn_blocking` closures, so the awaiting
    // future holds the script result alone and callers never have to prove a
    // Steel engine `Send` through their own futures.
    tokio::task::spawn_blocking(move || {
        let mut vm = get_fresh_engine()?;
        run_script(&mut vm, script, &target_type, context)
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
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let target_money_currency = context.target_money_currency().map(str::to_string);
    let target_money_rounding = context.target_money_rounding();
    let context = Arc::new(context);
    let _precision_guard = PrecisionGuard::enter();

    // Expose this request's context to the base-registered functions for
    // the duration of the run. The guard clears it again on drop.
    let _context_guard = ContextGuard::enter(context.clone());

    vm.compile_and_run_raw_program(script.clone())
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
            let ledger_effects = context
                .ledger_effects()
                .map_err(ExecutionError::RuntimeError)?;
            match target_type {
                "STRINGS" => process_string_results(
                    results,
                    target_money_currency.as_deref(),
                    target_money_rounding,
                    ledger_effects,
                ),
                _ => Err(ExecutionError::UnsupportedType(target_type.to_string())),
            }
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
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let target_type = target_type.to_string();
    tokio::task::spawn_blocking(move || {
        let pool = engine_pool();
        let checked_out = pool_lock(pool)?.pop();
        let mut pooled = match checked_out {
            Some(pooled) => pooled,
            None => PooledEngine::new()?,
        };

        // A panic inside the run unwinds past the return below, so the engine
        // is dropped rather than pooled, which is the conservative choice.
        let result = run_script(&mut pooled.engine, script, &target_type, context);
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

fn process_string_results(
    results: Vec<SteelVal>,
    target_money_currency: Option<&str>,
    target_money_rounding: common::proto::komp_ac::table_definition::MoneyRounding,
    ledger_effects: ScriptLedgerEffects,
) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();

    for result in results {
        let result_str = if let Some(expected_currency) = target_money_currency {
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
            money_text(&crate::column_types::money::round_money(
                *money.inner(),
                target_money_rounding,
            ))
        } else if let Ok(decimal) = common::steel::decimal::ScriptDecimal::from_steelval(&result) {
            common::decimal::format_decimal(decimal.inner())
        } else {
            match result {
                SteelVal::Void => String::new(),
                SteelVal::StringV(value) => value.to_string(),
                SteelVal::NumV(value) => {
                    return Err(ExecutionError::TypeConversionError(crate::i18n::text_args(
                        "server-detail-ee0ca680c01b",
                        &[("v0", format!("{:?}", value))],
                    )));
                }
                SteelVal::IntV(value) => value.to_string(),
                SteelVal::BoolV(value) => value.to_string(),
                _ => {
                    error!("Unexpected result type: {:?}", result);
                    return Err(ExecutionError::TypeConversionError(crate::i18n::text_args(
                        "server-detail-7bce95ef3a7c",
                        &[("v0", format!("{:?}", result))],
                    )));
                }
            }
        };
        strings.push(result_str);
    }

    if ledger_effects.is_empty() {
        Ok(Value::Strings(strings))
    } else {
        Ok(Value::StringsWithLedgerEffects {
            values: strings,
            effects: ledger_effects,
        })
    }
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
                common::steel::decimal::ScriptDecimal::from_steelval(value).unwrap().inner(),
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
                common::steel::decimal_transform::transform(r#"(decimal-add 1.5 2.5)"#)
                    .unwrap(),
            )
            .expect("decimal math should run with no request context");
        // The exact formatting isn't the point - the engine simply has the
        // math functions available without any per-request registration.
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn typed_decimal_results_write_canonical_text() {
        use steel::rvals::IntoSteelVal;
        let decimal = common::steel::decimal::ScriptDecimal::new(Decimal::new(350, 2));
        let result = process_string_results(
            vec![decimal.into_steelval().unwrap(), SteelVal::StringV("2".into()), SteelVal::BoolV(true)],
            None,
            common::proto::komp_ac::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        ).unwrap();
        assert_eq!(result.into_strings_and_ledger_effects().0, vec!["3.50", "2", "true"]);
    }

    #[test]
    fn native_float_results_are_rejected() {
        let error = process_string_results(
            vec![SteelVal::NumV(0.1_f64 + 0.2_f64)],
            None,
            common::proto::komp_ac::table_definition::MoneyRounding::None,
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
                common::steel::decimal_transform::transform(r#"(money-mul (money-add (money-new "EUR" 10) (money-new "EUR" 2.5)) 2)"#)
                    .unwrap(),
            )
            .expect("money math should execute");

        let Value::Strings(values) = process_string_results(
            results,
            Some("EUR"),
            common::proto::komp_ac::table_definition::MoneyRounding::None,
            ScriptLedgerEffects::default(),
        )
        .unwrap() else {
            panic!("expected string values without quantity effects");
        };
        assert_eq!(values, vec!["25.00".to_string()]);
    }

    #[test]
    fn decimal_math_cannot_consume_money() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        assert!(
            vm.compile_and_run_raw_program(
                common::steel::decimal_transform::transform(r#"(decimal-add (money-new "EUR" 10) 1)"#)
                    .unwrap(),
            )
            .is_err()
        );
    }

    #[test]
    fn money_amount_can_feed_decimal_arithmetic() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let results = vm
            .compile_and_run_raw_program(
                common::steel::decimal_transform::transform(r#"(decimal-add (money-amount (money-new "EUR" 10) "EUR") 2.5)"#)
                    .unwrap(),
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
                execute_script_with_reused_engine(script.to_string(), "STRINGS", context(expected))
                    .await
                    .expect("reused engine should execute");
            let (values, effects) = result.into_strings_and_ledger_effects();
            assert_eq!(values, vec![expected.to_string()]);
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
            common::steel::decimal_transform::transform(r#"(quantity-subtract "product" "stock" 5)"#).unwrap(),
            "STRINGS",
            SteelContext::default(),
        )
        .await
        .unwrap();
        let (values, effects) = result.into_strings_and_ledger_effects();

        assert_eq!(values, vec!["5"]);
        assert_eq!(effects.quantity.len(), 1);
        assert_eq!(
            effects.quantity[0].operation,
            QuantityLedgerOperation::Subtract
        );
        assert_eq!(effects.quantity[0].target_table, "product");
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
        vm.compile_and_run_raw_program(common::steel::decimal_transform::transform(src).unwrap())
            .map_err(|e| e.to_string())
    }

    fn first_string(results: Vec<SteelVal>) -> String {
        match results.into_iter().next() {
            Some(SteelVal::StringV(s)) => s.to_string(),
            Some(value) => common::decimal::format_decimal(
                common::steel::decimal::ScriptDecimal::from_steelval(&value).unwrap().inner(),
            ),
            other => panic!("expected a leading result, got {:?}", other),
        }
    }

    #[test]
    fn precision_is_cleared_between_script_runs_on_the_same_thread() {
        validate_script_is_read_only(r#"(set-precision 2)"#)
            .expect("precision control is allowed inside a single script");

        let mut request_a = get_fresh_engine().expect("engine A");
        {
            let _guard = PrecisionGuard::enter();
            let _ = run(&mut request_a, r#"(set-precision 2)"#).expect("request A runs");
        }

        let mut request_b = get_fresh_engine().expect("engine B");
        let b_result = {
            let _guard = PrecisionGuard::enter();
            first_string(run(&mut request_b, r#"(decimal-div 10 3)"#).expect("request B runs"))
        };

        assert_ne!(
            b_result, "3.33",
            "request A's precision must not corrupt request B's rounding"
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
        let script = common::steel::decimal_transform::transform(script)
            .map_err(ExecutionError::RuntimeError)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        runtime
            .block_on(execute_script_with_reused_engine(
                script,
                "STRINGS",
                SteelContext::default(),
            ))
            .map(|value| value.into_strings_and_ledger_effects().0)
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
                        common::steel::decimal_transform::transform(
                            r#"(decimal-add (steel_get_column "test_table" "value") 1000)"#,
                        ).unwrap(),
                        "STRINGS",
                        context,
                    )
                    .await
                    .expect("pooled run");
                    (index, value.into_strings_and_ledger_effects().0)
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
            "STRINGS",
            SteelContext::default(),
        ));
        assert_send(&execute_script_with_reused_engine(
            String::new(),
            "STRINGS",
            SteelContext::default(),
        ));
    }

    #[test]
    fn money_script_rounding_is_selected_at_the_target_boundary() {
        use common::proto::komp_ac::table_definition::MoneyRounding;
        let mut vm = get_fresh_engine().unwrap();
        let script = r#"(money-div (money-new "EUR" 0.03) 2.0000000000000000000000000001)"#;
        let results = vm.compile_and_run_raw_program(common::steel::decimal_transform::transform(script).unwrap()).unwrap();
        assert_eq!(
            process_string_results(
                results,
                Some("EUR"),
                MoneyRounding::None,
                ScriptLedgerEffects::default()
            )
            .unwrap().into_strings_and_ledger_effects().0,
            vec!["0.015".to_string()]
        );
        let results = vm.compile_and_run_raw_program(common::steel::decimal_transform::transform(script).unwrap()).unwrap();
        let rounded = process_string_results(
            results,
            Some("EUR"),
            MoneyRounding::HalfUp,
            ScriptLedgerEffects::default(),
        )
        .unwrap();
        assert_eq!(
            rounded.into_strings_and_ledger_effects().0,
            vec!["0.02".to_string()]
        );
        let results = vm
            .compile_and_run_raw_program(
                common::steel::decimal_transform::transform(r#"(money-mul (money-div (money-new "EUR" 10) 3) 3)"#)
                    .unwrap(),
            )
            .unwrap();
        let exact = process_string_results(
            results,
            Some("EUR"),
            MoneyRounding::None,
            ScriptLedgerEffects::default(),
        )
        .unwrap();
        assert_eq!(
            exact.into_strings_and_ledger_effects().0,
            vec!["10.00".to_string()]
        );
    }
}
