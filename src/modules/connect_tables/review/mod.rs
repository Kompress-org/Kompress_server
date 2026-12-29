mod checklist;
mod data;
mod evaluate;
mod examples;
pub(crate) mod grpc;
mod made;
mod plan;
mod reduced;
mod repeats;
mod select;
mod sources;
mod taken;
mod write;

pub(super) use examples::Examples;
pub(super) use plan::certain::values as group_values;
pub(super) use made::made_rows;
pub(super) use taken::{lock_inputs, lock_owner, record_event};
pub(crate) use checklist::{Created, Direction, Known, OpenRows, Person, Refusals, create, labels, look};
pub(crate) use repeats::{Held, LinkedRow, Measure, Number, held};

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
