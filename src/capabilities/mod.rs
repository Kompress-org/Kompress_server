//! Built-in domain capabilities. Domain implementations register in `builtins`;
//! dispatch and shared context must not depend on any domain implementation.
//!
//! Hooks execute sequentially in registration order. A hook error aborts the
//! operation; the caller must roll back the shared transaction. Hooks must not
//! commit, start independent writes, or perform irreversible external effects.

mod bindings;
mod blueprint;
mod blueprint_contract;
mod builtins;
mod context;
mod definition;
mod index_projection;
mod public_projection;
mod profile;
mod registry;

pub(crate) use bindings::{ValueBinding, ValueBindings};
pub(crate) use blueprint::{BlueprintAction, BlueprintSettings, ProfileBlueprint, BlueprintPlanContext, BlueprintImportContext, BlueprintImportPhase, BlueprintTableIds};
pub(crate) use blueprint_contract::*;
pub(crate) use builtins::{registry, BuiltinCapabilityRegistry, BuiltinValueBindings, BuiltinIndexProjections, BuiltinPublicProjections};
pub(crate) use context::*;
pub(crate) use definition::*;
pub(crate) use profile::{ProfileCopyContext, ProfileCopyPhase};
pub(crate) use index_projection::{IndexProjection, IndexProjections};
pub(crate) use public_projection::{PublicProjection, PublicProjectionContext, PublicProjections};
pub(crate) use registry::{Capability, CapabilityRegistry};

#[cfg(test)]
mod tests;
