mod bindings;
mod blueprints;
mod builtins;
pub(crate) mod configuration;
mod conversion;
pub(crate) mod data_access;
mod data_exports;
mod definitions;
mod dispatch;
mod inventory_accounting;
mod profiles;
mod projections;
mod registry;
mod rows;
pub(crate) mod selection;
mod state;

use super::contracts::*;

pub(crate) use bindings::{ModuleValueBinding, ValueBindings};
pub(crate) use blueprints::{ModuleBlueprint, ModuleImportPlan};
pub(crate) use builtins::registry;
pub(crate) use configuration::ModuleScope;
pub(crate) use conversion::ModuleConversion;
pub(crate) use definitions::Outputs;
pub(crate) use dispatch::Module;
pub(crate) use inventory_accounting::InventoryDocumentPosting;
pub(crate) use projections::{ModuleIndexProjection, ModulePublicProjection};
pub(crate) use registry::{CapabilityRegistry, TableOwner};
pub(crate) use selection::{
    for_profile, for_profile_on, for_profiles, for_schema, for_schema_on, for_table, for_table_on,
};
pub(crate) use state::{
    ModuleDefinition, ModuleRowOptions, ModuleWriteOutput, ModuleWriteState, RowOptions,
};

pub(crate) type RowContext<'a, O = ModuleRowOptions> = super::contracts::RowContext<'a, O>;
pub(crate) type RowInput<'a, O = ModuleRowOptions> = super::contracts::RowInput<'a, O>;
pub(crate) type IndexProjections<T = ModuleIndexProjection> = super::contracts::IndexProjections<T>;
pub(crate) type PublicProjections<T = ModulePublicProjection> =
    super::contracts::PublicProjections<T>;
