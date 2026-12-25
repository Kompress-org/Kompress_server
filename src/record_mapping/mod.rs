//! Evaluate against a transaction snapshot, then compare or apply the same rows.
mod catalog;
mod evaluate;
mod write;
pub(crate) use crate::catalog::shared::cell::Cell;
pub(crate) use catalog::*;
pub(crate) use common::proto::kompress::record_mapping::*;
pub(crate) use evaluate::*;
use tonic::Status;
pub(crate) use write::*;
pub(crate) type Result<T> = std::result::Result<T, Status>;
pub(crate) fn invalid() -> Status {
    crate::i18n::status(tonic::Code::InvalidArgument, "server-record-mapping")
}
pub(crate) fn need<T>(x: &Option<T>) -> Result<&T> {
    x.as_ref().ok_or_else(invalid)
}
pub(crate) fn link(id: i64) -> Cell {
    Cell::Link { id, version: None }
}
pub(crate) fn table(name: &str, global: bool) -> Table {
    Table {
        id: 0,
        name: name.into(),
        global,
    }
}
pub(crate) fn column(t: &Table, name: &str) -> Column {
    Column {
        id: 0,
        table: Some(t.clone()),
        name: name.into(),
    }
}
