mod button;
mod checklist;
mod data;
mod evaluate;
pub(crate) mod grpc;
mod made;
mod plan;
mod reduced;
mod remaining;
mod repeats;
mod select;
mod sources;
mod taken;
mod write;

pub(super) use button::guard_success;
pub(super) use made::made_rows;
pub(super) use plan::certain::values;
pub(super) use taken::{lock_inputs, parse_owner, record_event};
pub(crate) use taken::{following, lock_owner, protection};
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

pub(super) fn child_lookups(def: &api::Connection) -> impl Iterator<Item = &api::Child> {
    def.groups.iter().filter(|group| group.each_of.is_none())
        .flat_map(plan::certain::values)
        .filter_map(|value| match &value.kind {
            Some(api::value::Kind::Child(child)) => Some(child),
            _ => None,
        })
}
