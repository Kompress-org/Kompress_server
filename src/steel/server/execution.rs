// src/steel/server/execution.rs

use super::functions::{
    QuantityEffect, QuantityEffectOperation, SteelContext,
};
use super::money::{
    ScriptMoney, money_abs, money_add, money_amount, money_div, money_eq, money_gt, money_gte,
    money_lt, money_lte, money_mul, money_new, money_sub,
};
use super::script_safety::validate_script_is_read_only;
use std::cell::RefCell;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock};
use steel::parser::interner::InternedString;
use steel::rvals::{FromSteelVal, SteelVal};
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel_decimal::{FunctionRegistry, set_execution_precision};
use thiserror::Error;
use tracing::{debug, error, warn};

thread_local! {
    /// The request context the currently-running script may read from.
    ///
    /// The engine's column/variable functions read this thread-local instead of
    /// capturing a per-request `Arc<SteelContext>`.
    /// It is set for the duration of a single script run by `ContextGuard` and
    /// cleared (restored) when the guard drops, so nothing bleeds across
    /// requests sharing a worker thread.
    static STEEL_CONTEXT: RefCell<Option<Arc<SteelContext>>> = const { RefCell::new(None) };
}

/// Builds a script engine: decimal math plus the context-backed column and
/// variable functions.
fn build_script_engine() -> Engine {
    let mut engine = Engine::new();
    register_decimal_math_functions(&mut engine);
    register_money_functions(&mut engine);
    register_context_functions(&mut engine);
    register_context_predicates(&mut engine);
    engine
}

/// Returns a fresh engine for a single script run.
///
/// `Engine::clone` shares global Steel state, so user scripts must not run on a
/// clone of a cached base engine. Rebuilding avoids cross-request contamination
/// if a script ever mutates its engine despite validation.
fn get_fresh_engine() -> Result<Engine, ExecutionError> {
    catch_unwind(AssertUnwindSafe(build_script_engine))
        .map_err(|_| ExecutionError::RuntimeError("Failed to initialize Steel engine".to_string()))
}

/// Disposable engine cache for one trusted batch/chunk.
///
/// Clones of a Steel engine share global state, so this must not be global or
/// thread-local. It is intended for admin bulk imports where startup cost matters
/// and the cache is dropped after the request finishes.
pub(crate) struct ScriptEngineCache {
    base: Engine,
}

impl ScriptEngineCache {
    pub(crate) fn new() -> Result<Self, ExecutionError> {
        get_fresh_engine().map(|base| Self { base })
    }

    fn clone_engine(&self) -> Result<Engine, ExecutionError> {
        catch_unwind(AssertUnwindSafe(|| self.base.clone()))
            .map_err(|_| ExecutionError::RuntimeError("Failed to clone Steel engine".to_string()))
    }
}

pub(crate) struct ScriptEngineCacheSet {
    caches: HashMap<String, ScriptEngineCache>,
}

impl ScriptEngineCacheSet {
    pub(crate) fn new() -> Self {
        Self {
            caches: HashMap::new(),
        }
    }

    fn clone_engine_for_script(&mut self, script: &str) -> Result<Engine, ExecutionError> {
        if !self.caches.contains_key(script) {
            self.caches
                .insert(script.to_string(), ScriptEngineCache::new()?);
        }

        self.caches
            .get(script)
            .ok_or_else(|| {
                ExecutionError::RuntimeError("Failed to initialize Steel engine cache".to_string())
            })?
            .clone_engine()
    }
}

/// Returns the context the currently-running script may read from, bumping the
/// `Arc` and releasing the borrow immediately so no `RefCell` borrow is held
/// across the blocking DB work inside `SteelContext`'s methods.
fn current_context() -> Result<Arc<SteelContext>, String> {
    STEEL_CONTEXT
        .with(|c| c.borrow().clone())
        .ok_or_else(|| "No active script context".to_string())
}

/// Sets `STEEL_CONTEXT` for the duration of a script run and restores the
/// previous value on drop (including on panic / early return).
struct ContextGuard {
    previous: Option<Arc<SteelContext>>,
}

impl ContextGuard {
    fn enter(context: Arc<SteelContext>) -> Self {
        let previous = STEEL_CONTEXT.with(|c| c.borrow_mut().replace(context));
        Self { previous }
    }
}

impl Drop for ContextGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        STEEL_CONTEXT.with(|c| *c.borrow_mut() = previous);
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

#[derive(Debug)]
pub enum Value {
    Strings(Vec<String>),
    StringsWithQuantityEffects {
        values: Vec<String>,
        quantity_effects: Vec<QuantityEffect>,
    },
}

impl Value {
    pub fn into_strings_and_quantity_effects(self) -> (Vec<String>, Vec<QuantityEffect>) {
        match self {
            Self::Strings(values) => (values, Vec::new()),
            Self::StringsWithQuantityEffects {
                values,
                quantity_effects,
            } => (values, quantity_effects),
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

pub async fn execute_script(
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|e| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", e))
    })?;

    // A fresh, isolated engine with every function (decimal math, column
    // access, variables) registered. It is intentionally not cloned from a
    // cached engine because Steel clones share global state.
    let vm = get_fresh_engine()?;

    execute_validated_script(vm, script, target_type, context).await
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
/// The fingerprint is what makes reuse safe. `validate_script_is_read_only`
/// works on surface syntax and rejects a fixed list of forms, so it cannot see
/// bindings introduced by macro expansion — `(struct foo (a))` expands to
/// several `define`s and passes the validator. A script that rebinds a
/// registered native (`money-mul`, say) would then corrupt every later request
/// that reused the same engine.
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

pub(crate) async fn execute_script_with_reused_engine(
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|e| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", e))
    })?;

    let pool = engine_pool();
    let checked_out = pool_lock(pool)?.pop();
    let PooledEngine {
        engine,
        baseline_globals,
        runs,
    } = match checked_out {
        Some(pooled) => pooled,
        None => PooledEngine::new()?,
    };

    // A panic inside the run drops the engine with the `?` below rather than
    // returning it to the pool, which is the conservative choice.
    let (result, engine) =
        execute_validated_script_returning_engine(engine, script, target_type, context).await?;

    let pooled = PooledEngine {
        engine,
        baseline_globals,
        runs: runs + 1,
    };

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
}

pub(crate) async fn execute_script_with_engine_cache(
    engine_caches: &mut ScriptEngineCacheSet,
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|e| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", e))
    })?;

    let vm = engine_caches.clone_engine_for_script(&script)?;

    execute_validated_script(vm, script, target_type, context).await
}

async fn execute_validated_script(
    vm: Engine,
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    execute_validated_script_returning_engine(vm, script, target_type, context)
        .await
        .map(|(result, _)| result)?
}

async fn execute_validated_script_returning_engine(
    mut vm: Engine,
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<(Result<Value, ExecutionError>, Engine), ExecutionError> {
    let target_money_currency = context.target_money_currency().map(str::to_string);
    let context = Arc::new(context);
    let target_type = target_type.to_string();

    // The VM is synchronous, so keep it off async runtime worker threads.
    tokio::task::spawn_blocking(move || {
        let _precision_guard = PrecisionGuard::enter();

        // Expose this request's context to the base-registered functions for
        // the duration of the run. The guard clears it again on drop.
        let _context_guard = ContextGuard::enter(context.clone());

        let result = vm
            .compile_and_run_raw_program(script.clone())
            .map_err(|e| {
                error!("Steel script execution failed: {}", e);
                error!("Script was: {}", script);
                error!(
                    "Available columns were: {:?}",
                    context.available_columns().collect::<Vec<_>>()
                );
                ExecutionError::RuntimeError(e.to_string())
            })
            .and_then(|results| {
                let quantity_effects = context
                    .quantity_effects()
                    .map_err(ExecutionError::RuntimeError)?;
                match target_type.as_str() {
                    "STRINGS" => process_string_results(
                        results,
                        target_money_currency.as_deref(),
                        quantity_effects,
                    ),
                    _ => Err(ExecutionError::UnsupportedType(target_type)),
                }
            });
        (result, vm)
    })
    .await
    .map_err(|e| ExecutionError::RuntimeError(format!("Steel execution thread failed: {}", e)))
}

/// Registers the column access functions on an engine. They read the
/// request context from `STEEL_CONTEXT` rather than capturing it, so they can be
/// registered without per-request data.
fn register_context_functions(vm: &mut Engine) {
    debug!("Registering context-backed Steel functions");

    vm.register_fn(
        "steel_get_column",
        |table: String, column: String| -> Result<SteelVal, String> {
            debug!(
                "steel_get_column called with table: '{}', column: '{}'",
                table, column
            );
            current_context()?
                .steel_get_column(&table, &column)
                .map_err(|e| {
                    error!("steel_get_column failed: {:?}", e);
                    e.to_string()
                })
        },
    );

    vm.register_fn(
        "steel_related_aggregate",
        |operation: String,
         table: String,
         column: String,
         anchor: String|
         -> Result<SteelVal, String> {
            current_context()?
                .steel_related_aggregate(&operation, &table, &column, &anchor)
                .map_err(|error| error.to_string())
        },
    );

    vm.register_fn(
        "steel_related_count_rows",
        |table: String, anchor: String| -> Result<SteelVal, String> {
            current_context()?
                .steel_related_count_rows(&table, &anchor)
                .map_err(|error| error.to_string())
        },
    );

    vm.register_fn(
        "steel_related_exists",
        |table: String, anchor: String| -> Result<SteelVal, String> {
            current_context()?
                .steel_related_exists(&table, &anchor)
                .map_err(|error| error.to_string())
        },
    );
    vm.register_fn(
        "quantity-add",
        |table: String, column: String, amount: SteelVal| -> Result<SteelVal, String> {
            current_context()?.record_quantity_effect(
                QuantityEffectOperation::Add,
                table,
                column,
                &amount,
            )?;
            Ok(amount)
        },
    );
    vm.register_fn(
        "quantity-subtract",
        |table: String, column: String, amount: SteelVal| -> Result<SteelVal, String> {
            current_context()?.record_quantity_effect(
                QuantityEffectOperation::Subtract,
                table,
                column,
                &amount,
            )?;
            Ok(amount)
        },
    );
}

/// Registers predicates backed by row data from the active `STEEL_CONTEXT`.
fn register_context_predicates(vm: &mut Engine) {
    vm.register_fn("has-var?", |name: String| -> bool {
        current_context()
            .map(|context| context.has_variable(&name))
            .unwrap_or(false)
    });
}

fn register_decimal_math_functions(vm: &mut Engine) {
    debug!("Registering decimal math functions");
    FunctionRegistry::register_all(vm);
}

fn register_money_functions(vm: &mut Engine) {
    vm.register_type::<ScriptMoney>("money?");
    vm.register_fn("money-new", money_new);
    vm.register_fn("money-add", money_add);
    vm.register_fn("money-sub", money_sub);
    vm.register_fn("money-mul", money_mul);
    vm.register_fn("money-div", money_div);
    vm.register_fn("money-abs", money_abs);
    vm.register_fn("money-amount", money_amount);
    vm.register_fn("money-eq", money_eq);
    vm.register_fn("money-gt", money_gt);
    vm.register_fn("money-gte", money_gte);
    vm.register_fn("money-lt", money_lt);
    vm.register_fn("money-lte", money_lte);
}

fn process_string_results(
    results: Vec<SteelVal>,
    target_money_currency: Option<&str>,
    quantity_effects: Vec<QuantityEffect>,
) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();

    for result in results {
        let result_str = if let Some(expected_currency) = target_money_currency {
            let money = ScriptMoney::from_steelval(&result).map_err(|_| {
                ExecutionError::TypeConversionError(format!(
                    "Money target requires a money result, got {:?}",
                    result
                ))
            })?;
            if money.inner().currency().iso_alpha_code != expected_currency {
                return Err(ExecutionError::TypeConversionError(format!(
                    "Money target uses {}, but script returned {}",
                    expected_currency,
                    money.inner().currency().iso_alpha_code
                )));
            }
            money.inner().amount().to_string()
        } else {
            match result {
                SteelVal::StringV(s) => s.to_string(),
                SteelVal::NumV(n) => n.to_string(),
                SteelVal::IntV(i) => i.to_string(),
                SteelVal::BoolV(b) => b.to_string(),
                _ => {
                    error!("Unexpected result type: {:?}", result);
                    return Err(ExecutionError::TypeConversionError(format!(
                        "Non-money target cannot receive money or unsupported value {:?}",
                        result
                    )));
                }
            }
        };
        strings.push(result_str);
    }

    if quantity_effects.is_empty() {
        Ok(Value::Strings(strings))
    } else {
        Ok(Value::StringsWithQuantityEffects {
            values: strings,
            quantity_effects,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::steel::server::functions::ScriptValue;
    use rust_decimal::Decimal;

    fn single_string_result(results: Vec<SteelVal>) -> String {
        match results.as_slice() {
            [SteelVal::StringV(value)] => value.to_string(),
            other => panic!("expected one string result, got {:?}", other),
        }
    }

    fn dummy_context(row_data: HashMap<String, String>) -> Arc<SteelContext> {
        let present_variables = row_data.keys().cloned().collect();
        let column_values = row_data
            .into_iter()
            .map(|(column, value)| {
                (
                    ("test_table".to_string(), column),
                    ScriptValue::Plain(value),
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
            .compile_and_run_raw_program(r#"(decimal-add "1.5" "2.5")"#)
            .expect("decimal math should run with no request context");
        // The exact formatting isn't the point - the engine simply has the
        // math functions available without any per-request registration.
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn money_math_runs_through_explicit_functions() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let results = vm
            .compile_and_run_raw_program(
                r#"(money-mul (money-add (money-new "EUR" "10") (money-new "EUR" "2.5")) "2")"#,
            )
            .expect("money math should execute");

        let Value::Strings(values) =
            process_string_results(results, Some("EUR"), Vec::new()).unwrap()
        else {
            panic!("expected string values without quantity effects");
        };
        assert_eq!(values, vec!["25.0".to_string()]);
    }

    #[test]
    fn decimal_math_cannot_consume_money() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        assert!(
            vm.compile_and_run_raw_program(r#"(decimal-add (money-new "EUR" "10") "1")"#,)
                .is_err()
        );
    }

    #[test]
    fn money_amount_can_feed_decimal_arithmetic() {
        let mut vm = get_fresh_engine().expect("engine should initialize");
        let results = vm
            .compile_and_run_raw_program(
                r#"(decimal-add (money-amount (money-new "EUR" "10") "EUR") "2.5")"#,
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
            ("approved".to_string(), "#true".to_string()),
        ])));

        assert_eq!(
            single_string_result(
                vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "amount")"#,)
                    .expect("current-table access should read prepared row data")
            ),
            "42"
        );
        assert_eq!(
            single_string_result(
                vm.compile_and_run_raw_program(r#"(steel_get_column "test_table" "approved")"#,)
                    .expect("prepared boolean values should be returned unchanged")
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
                        .compile_and_run_raw_program(r#"(steel_get_column "test_table" "value")"#,)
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
                        .compile_and_run_raw_program(r#"(steel_get_column "test_table" "value")"#,)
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
                    ScriptValue::Plain(value.to_string()),
                )]),
                HashMap::new(),
                HashMap::from([("value".to_string(), ())]).into_keys().collect(),
                None,
            )
        };

        for expected in ["first", "second"] {
            let result = execute_script_with_reused_engine(
                script.to_string(),
                "STRINGS",
                context(expected),
            )
            .await
            .expect("reused engine should execute");
            let (values, effects) = result.into_strings_and_quantity_effects();
            assert_eq!(values, vec![expected.to_string()]);
            assert!(effects.is_empty());
        }
    }

    /// `struct` is not in `FORBIDDEN_FORMS` and expands to several `define`s,
    /// so it reaches the engine and rebinds a registered native. Without the
    /// contamination check the poisoned engine goes back into the pool and the
    /// next request computes with the wrong `money-mul`.
    #[tokio::test]
    async fn a_script_that_rebinds_a_native_cannot_poison_the_pool() {
        let honest = r#"(steel_get_column "test_table" "value")"#;
        let context = || {
            SteelContext::new(
                HashMap::from([(
                    ("test_table".to_string(), "value".to_string()),
                    ScriptValue::Plain("honest".to_string()),
                )]),
                HashMap::new(),
                HashMap::from([("value".to_string(), ())]).into_keys().collect(),
                None,
            )
        };

        // Passes validation, rebinds `steel_get_column` on whichever engine runs it.
        let poison = "(struct steel_get_column (a))";
        validate_script_is_read_only(poison)
            .expect("struct passes the read-only validator, which is why the guard is needed");
        let _ =
            execute_script_with_reused_engine(poison.to_string(), "STRINGS", context()).await;

        // Every later request must still reach the real column accessor.
        for _ in 0..8 {
            let values =
                execute_script_with_reused_engine(honest.to_string(), "STRINGS", context())
                    .await
                    .expect("later requests must not inherit a rebound native")
                    .into_strings_and_quantity_effects()
                    .0;
            assert_eq!(
                values,
                vec!["honest".to_string()],
                "a pooled engine leaked a script-defined binding into a later request"
            );
        }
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

    #[tokio::test]
    async fn execute_script_rejects_define_before_engine_or_db_work() {
        let error = execute_script(
            r#"(define leaked "value")"#.to_string(),
            "STRINGS",
            SteelContext::default(),
        )
        .await
        .expect_err("define must be rejected before execution");

        assert!(error.to_string().contains("Unsafe Steel script rejected"));
    }

    #[tokio::test]
    async fn quantity_subtract_records_server_effect() {
        let result = execute_script(
            r#"(quantity-subtract "product" "stock" "5")"#.to_string(),
            "STRINGS",
            SteelContext::default(),
        )
        .await
        .unwrap();
        let (values, effects) = result.into_strings_and_quantity_effects();

        assert_eq!(values, vec!["5"]);
        assert_eq!(effects.len(), 1);
        assert_eq!(effects[0].operation, QuantityEffectOperation::Subtract);
        assert_eq!(effects[0].target_table, "product");
        assert_eq!(effects[0].target_column, "stock");
        assert_eq!(effects[0].amount, Decimal::from(5));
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

    fn run(vm: &mut Engine, src: &str) -> Result<Vec<SteelVal>, String> {
        vm.compile_and_run_raw_program(src.to_string())
            .map_err(|e| e.to_string())
    }

    fn first_string(results: Vec<SteelVal>) -> String {
        match results.into_iter().next() {
            Some(SteelVal::StringV(s)) => s.to_string(),
            other => panic!("expected a leading string result, got {:?}", other),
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
            first_string(run(&mut request_b, r#"(decimal-div "10" "3")"#).expect("request B runs"))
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

    #[test]
    fn disposable_engine_cache_does_not_leak_to_fresh_engines() {
        {
            let cache = ScriptEngineCache::new().expect("engine cache");
            let mut poisoner = cache.clone_engine().expect("cached engine clone");
            run(&mut poisoner, "(define cached_poison_marker 12345)").expect("define should run");
        }

        let mut fresh = get_fresh_engine().expect("fresh engine");
        assert!(
            run(&mut fresh, "cached_poison_marker").is_err(),
            "cached engine state must die with the disposable cache"
        );
    }

    #[test]
    fn engine_cache_set_is_scoped_by_script_text() {
        let mut caches = ScriptEngineCacheSet::new();

        let mut first_for_script_a = caches
            .clone_engine_for_script("(decimal-add \"1\" \"1\")")
            .expect("script A engine");
        run(&mut first_for_script_a, "(define script_a_marker 12345)").expect("define should run");

        let mut second_for_script_a = caches
            .clone_engine_for_script("(decimal-add \"1\" \"1\")")
            .expect("script A engine");
        assert!(
            run(&mut second_for_script_a, "script_a_marker").is_ok(),
            "same script should reuse the same disposable engine cache"
        );

        let mut script_b = caches
            .clone_engine_for_script("(decimal-add \"2\" \"2\")")
            .expect("script B engine");
        assert!(
            run(&mut script_b, "script_a_marker").is_err(),
            "different scripts must not share cached Steel globals"
        );
    }
}
