//! Built-in domain capabilities. Domain implementations register in `runtime::builtins`;
//! `runtime::dispatch` provides exhaustive enum dispatch. Shared contracts do not depend on
//! domain implementations or runtime dispatch.
//!
//! Hooks execute sequentially in registration order. A hook error aborts the
//! operation; the caller must roll back the shared transaction. Hooks must not
//! commit, start independent writes, or perform irreversible external effects.

pub(crate) mod contracts;
pub(crate) mod runtime;

pub(crate) use contracts::{
    BlueprintAction, BlueprintApplyResult, BlueprintImportContext, BlueprintImportPhase,
    BlueprintPlanContext, BlueprintTableIds, Capability, CreatedColumn, CreatedTables, ColumnCapability, ColumnContract,
    ConversionContract, LedgerPostingContract, LinkContract, ProjectionContract,
    ScriptContract, TableContract, ValidationContract,
    ColumnPolicy, ColumnPresentation, ColumnPresentationContext,
    ColumnRestrictions, ColumnRole, ColumnVisibility, DefinitionContext, DefinitionPhase,
    ExpansionContext, IndexColumn, IndexContext, IndexProjection, IntrinsicOptions,
    ManualIndexPolicy, ModuleContext, OperationContext, ProfileBlueprint,
    ProfileCopyContext, ProfileCopyPhase, PublicProjection,
    PublicProjectionContext, RowMutation, RowPhase, RowResponse, SystemTablePolicy,
    TableContext, ValueBinding,
};
pub(crate) use runtime::{
    CapabilityRegistry, IndexProjections, ModuleDefinition, ModuleRowOptions, ModuleScope,
    ModuleWriteOutput, ModuleWriteState, PublicProjections, RowContext, RowInput, RowOptions,
    ValueBindings, for_profile, for_profile_on, for_profiles, for_schema, for_schema_on,
    for_table, for_table_on, registry,
};

#[cfg(test)]
mod blueprint_tests;
#[cfg(test)]
mod configuration_tests;
#[cfg(test)]
mod storage_contract_tests;
#[cfg(test)]
mod tests;
