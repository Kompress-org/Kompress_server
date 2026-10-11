mod books;
pub(crate) mod capability;
mod closing;
mod closing_cases;
pub mod grpc;
mod inventory;
mod journal;
mod model;
mod obligations;
mod statements;
mod storage;
mod summary;

pub(crate) const ID: &str = "single_entry_accounting";

mod workflows;
