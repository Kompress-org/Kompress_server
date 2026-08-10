use std::cell::RefCell;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, OnceLock};

use steel::parser::interner::InternedString;
use steel::steel_vm::engine::Engine;
use steel_decimal::set_execution_precision;
use tracing::warn;

use super::builtins;
use super::builtins::functions::SteelContext;
use super::execution::{
    ExecutionError, Value, execute_validated_script, execute_validated_script_returning_engine,
};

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

/// Builds a script engine with every server-provided function registered.
fn build_script_engine() -> Engine {
    let mut engine = Engine::new();
    builtins::register_all(&mut engine);
    engine
}

/// Returns a fresh engine for a single script run.
///
/// `Engine::clone` shares global Steel state, so user scripts must not run on a
/// clone of a cached base engine. Rebuilding avoids cross-request contamination
/// if a script ever mutates its engine despite validation.
pub(crate) fn get_fresh_engine() -> Result<Engine, ExecutionError> {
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

    pub(crate) fn clone_engine(&self) -> Result<Engine, ExecutionError> {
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

    pub(crate) fn clone_engine_for_script(
        &mut self,
        script: &str,
    ) -> Result<Engine, ExecutionError> {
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
pub(crate) fn current_context() -> Result<Arc<SteelContext>, String> {
    STEEL_CONTEXT
        .with(|context| context.borrow().clone())
        .ok_or_else(|| "No active script context".to_string())
}

/// Sets `STEEL_CONTEXT` for the duration of a script run and restores the
/// previous value on drop (including on panic / early return).
pub(crate) struct ContextGuard {
    previous: Option<Arc<SteelContext>>,
}

impl ContextGuard {
    pub(crate) fn enter(context: Arc<SteelContext>) -> Self {
        let previous = STEEL_CONTEXT.with(|current| current.borrow_mut().replace(context));
        Self { previous }
    }
}

impl Drop for ContextGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        STEEL_CONTEXT.with(|current| *current.borrow_mut() = previous);
    }
}

/// Clears steel-decimal's thread-local precision for one script run.
///
/// Table scripts may call `(set-precision ...)`, and that setting lives in a
/// thread-local owned by steel-decimal. Clear it before and after execution so a
/// worker thread never carries decimal rounding policy between requests.
pub(crate) struct PrecisionGuard;

impl PrecisionGuard {
    pub(crate) fn enter() -> Self {
        set_execution_precision(None);
        Self
    }
}

impl Drop for PrecisionGuard {
    fn drop(&mut self) {
        set_execution_precision(None);
    }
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

pub(crate) async fn execute_script_with_reused_engine(
    script: String,
    target_type: &str,
    context: SteelContext,
) -> Result<Value, ExecutionError> {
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
    let vm = engine_caches.clone_engine_for_script(&script)?;
    execute_validated_script(vm, script, target_type, context).await
}
