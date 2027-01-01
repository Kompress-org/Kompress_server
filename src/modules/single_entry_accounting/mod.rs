mod blueprint;
mod books;
pub(crate) mod capability;
mod closing;
mod form;
pub mod grpc;
mod inventory;
mod journal;
mod model;
mod obligations;
mod posting;
mod statements;
mod storage;
mod stored;
mod summary;

pub(crate) const ID: &str = "single_entry_accounting";

mod workflows;
