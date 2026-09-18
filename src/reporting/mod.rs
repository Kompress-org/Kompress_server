mod assets;
pub(crate) mod blueprint;
mod authorization;
#[cfg(feature = "datafusion")]
mod execution;
mod parameters;
mod preferences;
mod service;
mod store;

use crate::analytics::AnalyticsServiceImpl;
use sqlx::PgPool;

pub use common::proto::komp_ac::analytics::reporting_service_server::ReportingServiceServer;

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
