//! Analytics implementation used when the `datafusion` feature is disabled.

use std::pin::Pin;

use common::proto::komp_ac::analytics::analytics_service_server::AnalyticsService;
pub use common::proto::komp_ac::analytics::analytics_service_server::AnalyticsServiceServer;
use common::proto::komp_ac::analytics::{
    AnalyticsResultBatch, ExecuteAnalyticsQueryRequest, GetAnalyticsCatalogRequest,
    GetAnalyticsCatalogResponse,
};
use tonic::{Request, Response, Status};

use crate::db::DatabaseConfig;

pub struct AnalyticsEngine;

impl AnalyticsEngine {
    pub async fn new(_config: &DatabaseConfig) -> Result<Self, Box<dyn std::error::Error>> {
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
    type ExecuteAnalyticsQueryStream = Pin<
        Box<dyn tokio_stream::Stream<Item = Result<AnalyticsResultBatch, Status>> + Send + 'static>,
    >;

    async fn get_analytics_catalog(
        &self,
        _request: Request<GetAnalyticsCatalogRequest>,
    ) -> Result<Response<GetAnalyticsCatalogResponse>, Status> {
        Err(Status::unimplemented(
            "Analytics requires the datafusion feature",
        ))
    }

    async fn execute_analytics_query(
        &self,
        _request: Request<ExecuteAnalyticsQueryRequest>,
    ) -> Result<Response<Self::ExecuteAnalyticsQueryStream>, Status> {
        Err(Status::unimplemented(
            "Analytics requires the datafusion feature",
        ))
    }
}
