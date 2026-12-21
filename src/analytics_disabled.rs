//! Analytics implementation used when the `datafusion` feature is disabled.

use common::proto::kompress::analytics::analytics_service_server::AnalyticsService;
pub use common::proto::kompress::analytics::analytics_service_server::AnalyticsServiceServer;
use common::proto::kompress::analytics::{
    AnalyticsResultBatch, ExecuteAnalyticsQueryRequest, GetAnalyticsCatalogRequest,
    GetAnalyticsCatalogResponse,
};
use tonic::{Request, Response, Status};

use crate::db::DatabaseConfig;

pub struct AnalyticsEngine;

impl AnalyticsEngine {
    pub async fn new(_config: &DatabaseConfig, _db_pool: &sqlx::PgPool) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(Self)
    }
}

pub struct AnalyticsRuntime;

impl AnalyticsRuntime {
    pub fn new(_db_pool: sqlx::PgPool, _engine: AnalyticsEngine) -> Self {
        Self
    }
}

#[derive(Clone)]
pub struct AnalyticsServiceImpl;

impl AnalyticsServiceImpl {
    pub fn new(_runtime: AnalyticsRuntime) -> Self {
        Self
    }
}

#[tonic::async_trait]
impl AnalyticsService for AnalyticsServiceImpl {
    type ExecuteAnalyticsQueryStream = tokio_stream::Empty<Result<AnalyticsResultBatch, Status>>;

    async fn get_analytics_catalog(
        &self,
        _request: Request<GetAnalyticsCatalogRequest>,
    ) -> Result<Response<GetAnalyticsCatalogResponse>, Status> {
        Err(crate::i18n::status(
            tonic::Code::Unimplemented,
            "server-b6557cf50de8",
        ))
    }

    async fn execute_analytics_query(
        &self,
        _request: Request<ExecuteAnalyticsQueryRequest>,
    ) -> Result<Response<Self::ExecuteAnalyticsQueryStream>, Status> {
        Err(crate::i18n::status(
            tonic::Code::Unimplemented,
            "server-b6557cf50de8",
        ))
    }
}
