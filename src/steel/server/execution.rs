// src/steel/server/execution.rs

use super::functions::SteelContext;
use super::money::{
    ScriptMoney, money_abs, money_add, money_amount, money_div, money_eq, money_gt, money_gte,
    money_lt, money_lte, money_mul, money_new, money_sub,
};
#[cfg(test)]
use super::money::money_from_strings;
use super::script_safety::validate_script_is_read_only;
use crate::accounting::{PostingLine, PostingPlan};
use std::cell::RefCell;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use steel::rvals::{FromSteelVal, SteelVal};
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel_decimal::{FunctionRegistry, set_execution_precision};
use thiserror::Error;
use tracing::{debug, error};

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

fn build_posting_engine() -> Engine {
    let mut engine = Engine::new();
    register_stored_money_functions(&mut engine);
    register_context_functions(&mut engine);
    register_context_predicates(&mut engine);
    register_posting_functions(&mut engine);
    engine
}

fn get_fresh_posting_engine() -> Result<Engine, ExecutionError> {
    catch_unwind(AssertUnwindSafe(build_posting_engine))
        .map_err(|_| ExecutionError::RuntimeError("Failed to initialize posting engine".to_string()))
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

pub async fn execute_posting_script(
    script: String,
    context: SteelContext,
) -> Result<PostingPlan, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|error| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", error))
    })?;

    let mut vm = get_fresh_posting_engine()?;
    let context = Arc::new(context);

    tokio::task::spawn_blocking(move || {
        let _precision_guard = PrecisionGuard::enter();
        let _context_guard = ContextGuard::enter(context.clone());
        let results = vm.compile_and_run_raw_program(script.clone()).map_err(|error| {
            error!("Steel posting script execution failed: {}", error);
            error!("Posting script was: {}", script);
            error!(
                "Available columns were: {:?}",
                context.available_columns().collect::<Vec<_>>()
            );
            ExecutionError::RuntimeError(error.to_string())
        })?;

        let [result] = results.as_slice() else {
            return Err(ExecutionError::TypeConversionError(
                "A posting script must return exactly one posting plan".to_string(),
            ));
        };
        PostingPlan::from_steelval(result).map_err(|_| {
            ExecutionError::TypeConversionError(
                "A posting script must return (posting (list (debit ...) (credit ...)))"
                    .to_string(),
            )
        })
    })
    .await
    .map_err(|error| {
        ExecutionError::RuntimeError(format!("Steel posting thread failed: {}", error))
    })?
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
    mut vm: Engine,
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
    let target_money_currency = context.target_money_currency().map(str::to_string);
    let context = Arc::new(context);
    let target_type = target_type.to_string();

    // The VM is synchronous, so keep it off async runtime worker threads.
    tokio::task::spawn_blocking(move || {
        let _precision_guard = PrecisionGuard::enter();

        // Expose this request's context to the base-registered functions for
        // the duration of the run. The guard clears it again on drop.
        let _context_guard = ContextGuard::enter(context.clone());

        let results = vm
            .compile_and_run_raw_program(script.clone())
            .map_err(|e| {
                error!("Steel script execution failed: {}", e);
                error!("Script was: {}", script);
                error!(
                    "Available columns were: {:?}",
                    context.available_columns().collect::<Vec<_>>()
                );
                ExecutionError::RuntimeError(e.to_string())
            })?;

        match target_type.as_str() {
            "STRINGS" => process_string_results(results, target_money_currency.as_deref()),
            _ => Err(ExecutionError::UnsupportedType(target_type)),
        }
    })
    .await
    .map_err(|e| ExecutionError::RuntimeError(format!("Steel execution thread failed: {}", e)))?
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

fn register_stored_money_functions(vm: &mut Engine) {
    vm.register_type::<ScriptMoney>("money?");
    vm.register_fn("money-add", money_add);
    vm.register_fn("money-sub", money_sub);
    vm.register_fn("money-abs", money_abs);
    vm.register_fn("money-eq", money_eq);
    vm.register_fn("money-gt", money_gt);
    vm.register_fn("money-gte", money_gte);
    vm.register_fn("money-lt", money_lt);
    vm.register_fn("money-lte", money_lte);
}

fn register_posting_functions(vm: &mut Engine) {
    vm.register_type::<PostingLine>("posting-line?");
    vm.register_type::<PostingPlan>("posting-plan?");
    vm.register_fn(
        "debit",
        |account_code: String, money: ScriptMoney| -> Result<PostingLine, String> {
            PostingLine::debit(account_code, money.into_inner(), String::new())
        },
    );
    vm.register_fn(
        "credit",
        |account_code: String, money: ScriptMoney| -> Result<PostingLine, String> {
            PostingLine::credit(account_code, money.into_inner(), String::new())
        },
    );
    vm.register_fn(
        "debit-described",
        |account_code: String,
         money: ScriptMoney,
         description: String|
         -> Result<PostingLine, String> {
            PostingLine::debit(account_code, money.into_inner(), description)
        },
    );
    vm.register_fn(
        "credit-described",
        |account_code: String,
         money: ScriptMoney,
         description: String|
         -> Result<PostingLine, String> {
            PostingLine::credit(account_code, money.into_inner(), description)
        },
    );
    vm.register_fn("posting", |lines: Vec<PostingLine>| -> PostingPlan {
        PostingPlan::new(lines)
    });
}

fn process_string_results(
    results: Vec<SteelVal>,
    target_money_currency: Option<&str>,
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

    Ok(Value::Strings(strings))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::steel::server::functions::ScriptValue;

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

    fn posting_context(amount: &str) -> SteelContext {
        SteelContext::new(
            HashMap::from([(
                ("invoice".to_string(), "total".to_string()),
                ScriptValue::Money(
                    money_from_strings("EUR".to_string(), amount.to_string())
                        .expect("test money should be valid"),
                ),
            )]),
            HashMap::new(),
            ["total".to_string()].into_iter().collect(),
            None,
        )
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

        let Value::Strings(values) = process_string_results(results, Some("EUR")).unwrap();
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
    async fn posting_engine_returns_balanced_lines_from_stored_money() {
        let plan = execute_posting_script(
            r#"(posting (list
                    (debit-described "311" (steel_get_column "invoice" "total") "Receivable")
                    (credit-described "604" (steel_get_column "invoice" "total") "Revenue")))"#
                .to_string(),
            posting_context("120.00"),
        )
        .await
        .expect("posting script should execute")
        .validate()
        .expect("posting should balance");

        assert_eq!(plan.currency(), "EUR");
        assert_eq!(
            *plan.total_debit().amount(),
            rust_decimal::Decimal::from(120)
        );
        assert_eq!(plan.lines().len(), 2);
    }

    #[tokio::test]
    async fn posting_engine_accepts_one_line_for_an_open_journal() {
        let plan = execute_posting_script(
            r#"(posting (list
                    (debit "311" (steel_get_column "invoice" "total"))))"#
                .to_string(),
            posting_context("50.00"),
        )
        .await
        .expect("single-line posting script should execute")
        .validate()
        .expect("single journal contribution should be accepted");

        assert_eq!(
            *plan.total_debit().amount(),
            rust_decimal::Decimal::from(50)
        );
        assert_eq!(*plan.total_credit().amount(), rust_decimal::Decimal::ZERO);
        assert_eq!(
            *plan.balance().unwrap().amount(),
            rust_decimal::Decimal::from(-50)
        );
    }

    #[tokio::test]
    async fn posting_engine_does_not_expose_money_construction_or_rounding() {
        let constructed = execute_posting_script(
            r#"(posting (list
                    (debit "311" (money-new "EUR" "10"))
                    (credit "604" (money-new "EUR" "10"))))"#
                .to_string(),
            posting_context("120.00"),
        )
        .await;
        let rounded = execute_posting_script(
            r#"(decimal-round "120.005" "2")"#.to_string(),
            posting_context("120.00"),
        )
        .await;

        assert!(constructed.is_err());
        assert!(rounded.is_err());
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
