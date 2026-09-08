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
    BlueprintAction, BlueprintSettings, ProfileBlueprint, BlueprintPlanContext,
    BlueprintImportContext, BlueprintImportPhase, BlueprintTableIds, BlueprintApplyResult,
    TableContract, ColumnContract, OptionAliasContract, LinkContract, ProjectionContract,
    ValidationContract, ScriptContract, deserialize_blueprint_settings,
    Capability, ValueBinding, IndexProjection, PublicProjection, PublicProjectionContext,
    TableContext, RowResponse, RowMutation, RowPhase, DefinitionPhase, OperationContext, ModuleContext,
    ExpansionContext, ColumnPolicy, DefinitionContext, IndexColumn, IndexContext,
    ColumnRestrictions, ManualIndexPolicy, IntrinsicOptions, ColumnCapability,
    ColumnVisibility, ColumnPresentation, ColumnPresentationContext, SystemTablePolicy, ColumnRole,
    ProfileCopyContext, ProfileCopyPhase,
};
pub(crate) use runtime::{
    registry, CapabilityRegistry, ModuleScope,
    for_profile, for_profile_on, for_schema, for_schema_on, for_table, for_table_on,
    ValueBindings, IndexProjections, PublicProjections, RowContext, RowInput, RowOptions,
    ModuleDefinition, ModuleWriteState, ModuleWriteOutput, ModuleRowOptions, RowOptionsRequest,
};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod storage_contract_tests;
#[cfg(test)]
mod blueprint_tests;
#[cfg(test)]
mod configuration_tests;
