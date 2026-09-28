mod acquisition;
mod accounting;
mod accounting_closure;
mod accounting_effects;
mod accounting_guard;
mod accounting_rules;
mod allocation;
mod api;
mod api_contract;
mod binding;
mod binding_api;
mod explanations;
mod location_api;
mod calculation;
mod capability;
mod configuration;
mod configuration_model;
mod documents;
mod engine;
mod impact;
pub(crate) mod grpc;
mod model;
mod movement_corrections;
#[cfg(test)]
mod movement_correction_tests;
mod operation_model;
mod operations;
mod quantity;
mod quantity_target;
mod recognition;
mod schema;
mod snapshot;
mod snapshot_codec;
mod tables;

pub(crate) use capability::InventoryValuationCapability;
pub(crate) use documents::{review_change, review_changes, DocumentBatch, DocumentChange};
pub(crate) use accounting::capture_document_posting;
pub(crate) use accounting_closure::guard_accounting_close;
pub(crate) use accounting_guard::{guard_accounting_journal, guard_accounting_row};
pub(crate) use quantity::{LedgerPermit, authorize_ledger_change, source_quantity_permit};
pub(crate) use quantity_target::require_unmanaged_stream;

#[cfg(test)]
mod accounting_effects_tests;
#[cfg(test)]
mod accounting_tests;
#[cfg(test)]
mod api_tests;
#[cfg(test)]
mod document_tests;
#[cfg(test)]
mod recognition_tests;
#[cfg(test)]
mod configuration_tests;
#[cfg(test)]
mod calculation_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod quantity_tests;
#[cfg(test)]
mod operation_tests;
#[cfg(test)]
mod tests;
