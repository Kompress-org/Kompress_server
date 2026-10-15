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
    catch_unwind(AssertUnwindSafe(build_script_engine)).map_err(|payload| {
        RuntimeError(format!(
            "Failed to initialize Steel engine: {}",
            crate::error::panic_detail(payload.as_ref())
        ))
    })
}
