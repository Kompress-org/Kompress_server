//! Posting templates (predkontácie): predefined postings an accountant applies
//! by filling in a few values. A template names the accounting table it writes
//! to, the inputs to ask for, and one line per generated row with its account,
//! side, and amount script. Applying it inserts ordinary rows through the
//! table-data path, so accounting posts them like rows typed by hand.

mod apply;
mod capability;
mod configuration;
mod evaluate;
pub mod grpc;
mod model;
mod schema;
mod script;
mod storage;
mod tables;

pub(crate) use capability::PostingTemplatesCapability;
pub(crate) use apply::apply_in_batch;

pub(super) const ID: &str = "posting_templates";

#[cfg(test)]
mod tests;
