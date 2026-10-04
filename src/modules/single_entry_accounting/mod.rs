mod books;
pub(crate) mod capability;
mod closing;
pub mod grpc;
mod journal;
mod model;
mod obligations;
mod statements;
mod storage;

pub(crate) const ID: &str = "single_entry_accounting";

mod workflows;
