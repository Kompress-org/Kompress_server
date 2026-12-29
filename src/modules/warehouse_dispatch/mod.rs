use common::proto::kompress::{connect_tables as ct, warehouse_dispatch as api};
use tonic::{Code, Status};

mod blueprint;
mod capability;
mod definition;
mod dispatch;
mod state;
#[cfg(test)]
mod tests;

pub(crate) use capability::WarehouseDispatchCapability;
pub(crate) use dispatch::Service;

pub(crate) const ID: &str = "warehouse_dispatch";

type Result<T> = std::result::Result<T, Status>;

fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-dispatch-invalid")
}

fn need<T>(item: &Option<T>) -> Result<&T> {
    item.as_ref().ok_or_else(invalid)
}

fn refused(reason: &'static str) -> Status {
    crate::i18n::status(Code::FailedPrecondition, reason)
}
