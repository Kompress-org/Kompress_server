mod data;
mod evaluate;
pub(crate) mod grpc;
mod made;
mod plan;
mod reduced;
mod select;
mod sources;
mod taken;
mod waiting;
mod write;

pub(super) use made::made_rows;
pub(super) use taken::{lock_inputs, lock_owner, record_event};
pub(crate) use waiting::Waiting;

#[cfg(test)]
mod tests;

use crate::catalog::shared::cell::Cell;
use crate::table_validation::calculated::{InputSource, blank};
use common::proto::kompress::connect_tables as api;
use tonic::{Code, Status};

type Result<T> = std::result::Result<T, Status>;

fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-connect-review-invalid")
}

fn missing() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-connect-review-missing")
}

fn need<T>(value: &Option<T>) -> Result<&T> {
    value.as_ref().ok_or_else(invalid)
}

fn link(id: i64) -> Cell {
    Cell::Link { id, version: None }
}
