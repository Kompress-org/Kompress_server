use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use steel::steel_vm::engine::Engine;
use thiserror::Error;

use super::builtins;

#[derive(Debug, Error)]
#[error("{0}")]
pub(crate) struct RuntimeError(String);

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
pub(crate) fn get_fresh_engine() -> Result<Engine, RuntimeError> {
    catch_unwind(AssertUnwindSafe(build_script_engine))
        .map_err(|payload| RuntimeError(format!("Failed to initialize Steel engine: {}", crate::error::panic_detail(payload.as_ref()))))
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
    pub(crate) fn new() -> Result<Self, RuntimeError> {
        get_fresh_engine().map(|base| Self { base })
    }

    pub(crate) fn clone_engine(&self) -> Result<Engine, RuntimeError> {
        catch_unwind(AssertUnwindSafe(|| self.base.clone()))
            .map_err(|payload| RuntimeError(format!("Failed to clone Steel engine: {}", crate::error::panic_detail(payload.as_ref()))))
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
    ) -> Result<Engine, RuntimeError> {
        if !self.caches.contains_key(script) {
            self.caches
                .insert(script.to_string(), ScriptEngineCache::new()?);
        }

        self.caches
            .get(script)
            .ok_or_else(|| {
                RuntimeError("Failed to initialize Steel engine cache".to_string())
            })?
            .clone_engine()
    }
}
