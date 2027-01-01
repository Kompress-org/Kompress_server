mod assets;
mod authorization;
pub(crate) mod blueprint;
#[cfg(feature = "datafusion")]
mod execution;
mod parameters;
mod preferences;
mod service;
mod store;
#[cfg(test)]
mod stored_shape;

use crate::analytics::AnalyticsServiceImpl;
use sqlx::PgPool;

pub use common::proto::kompress::analytics::reporting_service_server::ReportingServiceServer;

#[derive(Clone)]
pub struct ReportingServiceImpl {
    pool: PgPool,
    analytics: AnalyticsServiceImpl,
}

impl ReportingServiceImpl {
    pub fn new(pool: PgPool, analytics: AnalyticsServiceImpl) -> Self {
        Self { pool, analytics }
    }
}
