mod capability;
mod review;
mod setup;

pub(crate) use capability::ConnectTablesCapability;
pub(crate) use review::grpc::ReviewService;
pub(crate) use setup::SetupService;

pub(crate) const ID: &str = "connect_tables";
