//! Built-in domain capabilities. Domain implementations register in `builtins`;
//! dispatch and shared context must not depend on any domain implementation.
//!
//! Hooks execute sequentially in registration order. A hook error aborts the
//! operation; the caller must roll back the shared transaction. Hooks must not
//! commit, start independent writes, or perform irreversible external effects.

mod builtins;
mod context;
mod definition;
mod registry;

pub(crate) use builtins::registry;
pub(crate) use context::*;
pub(crate) use definition::*;
pub(crate) use registry::{Capability, CapabilityRegistry, HookFuture};

#[cfg(test)]
mod tests;
