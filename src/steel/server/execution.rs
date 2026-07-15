// src/steel/server/execution.rs

use super::functions::SteelContext;
use super::script_safety::validate_script_is_read_only;
use once_cell::sync::Lazy;
use regex::Regex;
use sqlx::PgPool;
use std::cell::RefCell;
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use steel::rvals::SteelVal;
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;
use steel_decimal::{set_execution_precision, FunctionRegistry};
use thiserror::Error;
use tracing::{debug, error, warn};

// Compile regex once at startup - this is safe because the pattern is a constant
#[allow(clippy::expect_used)]
static COLUMN_PATTERN: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r#"\(\s*steel_get_column\s+"([^"]+)"\s+"([^"]+)"\s*\)"#)
        .expect("COLUMN_PATTERN regex is invalid - this is a programmer error")
});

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
    register_context_functions(&mut engine);
    register_context_variables(&mut engine);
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
        catch_unwind(AssertUnwindSafe(|| self.base.clone())).map_err(|_| {
            ExecutionError::RuntimeError("Failed to clone Steel engine".to_string())
        })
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

/// Upgrades steel_get_column to steel_get_column_with_index when FK is present in row_data.
/// This function never panics - it returns the original script if anything goes wrong.
fn auto_promote_with_index(
    script: &str,
    current_table: &str,
    row_data: &HashMap<String, String>,
) -> String {
    COLUMN_PATTERN
        .replace_all(script, |caps: &regex::Captures| {
            // Extract table and column from capture groups
            // These should always exist if the regex matched, but we handle the case safely
            let table = match caps.get(1) {
                Some(m) => m.as_str(),
                None => {
                    warn!("Regex matched but group 1 missing - this shouldn't happen");
                    return caps[0].to_string();
                }
            };

            let column = match caps.get(2) {
                Some(m) => m.as_str(),
                None => {
                    warn!("Regex matched but group 2 missing - this shouldn't happen");
                    return caps[0].to_string();
                }
            };

            // Only upgrade cross-table calls if FK is present in the request data
            if table != current_table {
                let fk_key = format!("{}_id", table);
                if let Some(id_str) = row_data.get(&fk_key) {
                    match id_str.parse::<i64>() {
                        Ok(id) => {
                            return format!(
                                r#"(steel_get_column_with_index "{}" {} "{}")"#,
                                table, id, column
                            );
                        }
                        Err(e) => {
                            debug!("FK value '{}' is not a valid i64: {}", id_str, e);
                        }
                    }
                }
            }

            caps[0].to_string()
        })
        .into_owned()
}

use common::proto::komp_ac::table_definition::ColumnDefinition;

/// Converts row data boolean values to Steel script format during context initialization.
/// Returns an error if the table definition cannot be found or parsed.
pub async fn convert_row_data_for_steel(
    db_pool: &PgPool,
    schema_id: i64,
    table_name: &str,
    row_data: &mut HashMap<String, String>,
) -> Result<(), sqlx::Error> {
    let table_def = sqlx::query!(
        r#"
        SELECT columns FROM table_definitions
        WHERE schema_id = $1 AND table_name = $2
        "#,
        schema_id,
        table_name
    )
    .fetch_optional(db_pool)
    .await?
    .ok_or_else(|| sqlx::Error::RowNotFound)?;

    // Parse column definitions to identify boolean columns
    match serde_json::from_value::<Vec<ColumnDefinition>>(table_def.columns) {
        Ok(columns) => {
            for col_def in columns {
                // Safe split - split() always returns at least one element
                let normalized_type = col_def
                    .field_type
                    .to_uppercase()
                    .split('(')
                    .next()
                    .unwrap_or("") // Safe: split() always has at least one element
                    .to_string();

                if normalized_type == "BOOLEAN" || normalized_type == "BOOL" {
                    if let Some(value) = row_data.get_mut(&col_def.name) {
                        *value = match value.to_lowercase().as_str() {
                            "true" | "t" | "1" | "yes" | "on" => "#true".to_string(),
                            "false" | "f" | "0" | "no" | "off" => "#false".to_string(),
                            _ => {
                                debug!("Unrecognized boolean value '{}' for column '{}', keeping as-is", 
                                       value, col_def.name);
                                value.clone()
                            }
                        };
                    }
                }
            }
        }
        Err(e) => {
            warn!("Failed to parse column definitions: {}", e);
            // Don't fail - just skip boolean conversion
        }
    }

    Ok(())
}

pub async fn create_steel_context_with_boolean_conversion(
    current_table: String,
    schema_id: i64,
    schema_name: String,
    mut row_data: HashMap<String, String>,
    db_pool: Arc<PgPool>,
    value_overrides: HashMap<(String, i64, String), String>,
) -> Result<SteelContext, ExecutionError> {
    convert_row_data_for_steel(&db_pool, schema_id, &current_table, &mut row_data)
        .await
        .map_err(|e| {
            error!("Failed to convert row data for Steel: {}", e);
            ExecutionError::RuntimeError(format!("Failed to convert row data: {}", e))
        })?;

    Ok(SteelContext {
        current_table,
        schema_id,
        schema_name,
        row_data,
        db_pool,
        value_overrides,
    })
}

pub async fn execute_script(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    execute_script_with_overrides(
        script,
        target_type,
        db_pool,
        schema_id,
        schema_name,
        current_table,
        row_data,
        HashMap::new(),
    )
    .await
}

pub async fn execute_script_with_overrides(
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
    value_overrides: HashMap<(String, i64, String), String>,
) -> Result<Value, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|e| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", e))
    })?;

    // A fresh, isolated engine with every function (decimal math, column
    // access, variables) registered. It is intentionally not cloned from a
    // cached engine because Steel clones share global state.
    let vm = get_fresh_engine()?;

    execute_validated_script(
        vm,
        script,
        target_type,
        db_pool,
        schema_id,
        schema_name,
        current_table,
        row_data,
        value_overrides,
    )
    .await
}

pub(crate) async fn execute_script_with_engine_cache(
    engine_caches: &mut ScriptEngineCacheSet,
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
) -> Result<Value, ExecutionError> {
    validate_script_is_read_only(&script).map_err(|e| {
        ExecutionError::RuntimeError(format!("Unsafe Steel script rejected: {}", e))
    })?;

    let vm = engine_caches.clone_engine_for_script(&script)?;

    execute_validated_script(
        vm,
        script,
        target_type,
        db_pool,
        schema_id,
        schema_name,
        current_table,
        row_data,
        HashMap::new(),
    )
    .await
}

async fn execute_validated_script(
    mut vm: Engine,
    script: String,
    target_type: &str,
    db_pool: Arc<PgPool>,
    schema_id: i64,
    schema_name: String,
    current_table: String,
    row_data: HashMap<String, String>,
    value_overrides: HashMap<(String, i64, String), String>,
) -> Result<Value, ExecutionError> {
    // Upgrade to with_index based on FK presence in the posted data
    let script = auto_promote_with_index(&script, &current_table, &row_data);

    let context = create_steel_context_with_boolean_conversion(
        current_table.clone(),
        schema_id,
        schema_name,
        row_data.clone(),
        db_pool.clone(),
        value_overrides,
    )
    .await?;

    let context = Arc::new(context);

    let _precision_guard = PrecisionGuard::enter();

    // Expose this request's context to the base-registered functions for the
    // duration of the run. The guard clears it again on drop.
    let _context_guard = ContextGuard::enter(context.clone());

    let results = vm
        .compile_and_run_raw_program(script.clone())
        .map_err(|e| {
            error!("Steel script execution failed: {}", e);
            error!("Script was: {}", script);
            error!("Available variables were: {:?}", context.row_data);
            ExecutionError::RuntimeError(e.to_string())
        })?;

    match target_type {
        "STRINGS" => process_string_results(results),
        _ => Err(ExecutionError::UnsupportedType(target_type.into())),
    }
}

/// Registers the column/SQL access functions on an engine. They read the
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
            current_context()?.steel_get_column(&table, &column).map_err(|e| {
                error!("steel_get_column failed: {:?}", e);
                e.to_string()
            })
        },
    );

    vm.register_fn(
        "steel_get_column_with_index",
        |table: String, index: i64, column: String| -> Result<SteelVal, String> {
            debug!(
                "steel_get_column_with_index called with table: '{}', index: {}, column: '{}'",
                table, index, column
            );
            current_context()?
                .steel_get_column_with_index(&table, index, &column)
                .map_err(|e| {
                    error!("steel_get_column_with_index failed: {:?}", e);
                    e.to_string()
                })
        },
    );

    vm.register_fn(
        "steel_query_sql",
        |query: String| -> Result<SteelVal, String> {
            debug!("steel_query_sql called with query: '{}'", query);
            current_context()?.steel_query_sql(&query).map_err(|e| {
                error!("steel_query_sql failed: {:?}", e);
                e.to_string()
            })
        },
    );
}

/// Registers `get-var` / `has-var?`, reading row data from the active
/// `STEEL_CONTEXT`. Replaces the per-request `FunctionRegistry::register_variables`
/// and the injected `(define …)` lines.
fn register_context_variables(vm: &mut Engine) {
    vm.register_fn("get-var", |name: String| -> Result<String, String> {
        let context = current_context()?;
        context
            .row_data
            .get(&name)
            .cloned()
            .ok_or_else(|| format!("Variable '{}' not found", name))
    });

    vm.register_fn("has-var?", |name: String| -> bool {
        current_context()
            .map(|context| context.row_data.contains_key(&name))
            .unwrap_or(false)
    });
}

fn register_decimal_math_functions(vm: &mut Engine) {
    debug!("Registering decimal math functions");
    FunctionRegistry::register_all(vm);
}

fn process_string_results(results: Vec<SteelVal>) -> Result<Value, ExecutionError> {
    let mut strings = Vec::new();

    for result in results {
        let result_str = match result {
            SteelVal::StringV(s) => s.to_string(),
            SteelVal::NumV(n) => n.to_string(),
            SteelVal::IntV(i) => i.to_string(),
            SteelVal::BoolV(b) => b.to_string(),
            _ => {
                error!("Unexpected result type: {:?}", result);
                return Err(ExecutionError::TypeConversionError(format!(
                    "Expected string-convertible type, got {:?}",
                    result
                )));
            }
        };
        strings.push(result_str);
    }

    Ok(Value::Strings(strings))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single_string_result(results: Vec<SteelVal>) -> String {
        match results.as_slice() {
            [SteelVal::StringV(value)] => value.to_string(),
            other => panic!("expected one string result, got {:?}", other),
        }
    }

    /// Builds a `SteelContext` for tests. The pool is created lazily and is
    /// never used by these tests (only `row_data` is read), so no database
    /// connection is required.
    fn dummy_context(row_data: HashMap<String, String>) -> Arc<SteelContext> {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/steel_test")
            .expect("lazy pool should construct without connecting");
        Arc::new(SteelContext {
            current_table: "test_table".to_string(),
            schema_id: 0,
            schema_name: "test_schema".to_string(),
            row_data,
            db_pool: Arc::new(pool),
            value_overrides: HashMap::new(),
        })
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

    #[tokio::test]
    async fn get_var_is_scoped_to_the_active_context() {
        let mut vm = get_fresh_engine().expect("engine should initialize");

        // No context active -> get-var must fail rather than read stale data.
        assert!(
            vm.compile_and_run_raw_program(r#"(get-var "amount")"#)
                .is_err(),
            "get-var must fail when no request context is active"
        );

        {
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([(
                "amount".to_string(),
                "42".to_string(),
            )])));

            assert_eq!(
                single_string_result(
                    vm.compile_and_run_raw_program(r#"(get-var "amount")"#)
                        .expect("get-var should read the active context")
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
        }

        // Guard dropped -> context cleared, nothing bleeds into the next run.
        assert!(
            vm.compile_and_run_raw_program(r#"(get-var "amount")"#)
                .is_err(),
            "request variables must not survive past their context guard"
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
                        .compile_and_run_raw_program(r#"(get-var "value")"#)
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
                        .compile_and_run_raw_program(r#"(get-var "value")"#)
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
            validate_script_is_read_only(r#"(decimal-add (get-var "left") (get-var "right"))"#)
                .expect("normal decimal script should be accepted");
            let _guard = ContextGuard::enter(dummy_context(HashMap::from([
                ("left".to_string(), "1".to_string()),
                ("right".to_string(), "2".to_string()),
            ])));

            single_string_result(
                first
                    .compile_and_run_raw_program(
                        r#"(decimal-add (get-var "left") (get-var "right"))"#,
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
                        r#"(decimal-add (get-var "left") (get-var "right"))"#,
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
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/steel_test")
            .expect("lazy pool should construct without connecting");

        let error = execute_script(
            r#"(define leaked "value")"#.to_string(),
            "STRINGS",
            Arc::new(pool),
            0,
            "test_schema".to_string(),
            "test_table".to_string(),
            HashMap::new(),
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
            current_context().unwrap().row_data.get("value").unwrap(),
            "outer"
        );

        {
            let _inner = ContextGuard::enter(dummy_context(HashMap::from([(
                "value".to_string(),
                "inner".to_string(),
            )])));
            assert_eq!(
                current_context().unwrap().row_data.get("value").unwrap(),
                "inner"
            );
        }

        // Inner guard dropped -> the outer context is restored, not cleared.
        assert_eq!(
            current_context().unwrap().row_data.get("value").unwrap(),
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
            first_string(
                run(&mut request_b, r#"(decimal-div "10" "3")"#).expect("request B runs"),
            )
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
        run(&mut first_for_script_a, "(define script_a_marker 12345)")
            .expect("define should run");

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
