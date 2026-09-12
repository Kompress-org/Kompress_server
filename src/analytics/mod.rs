//! DataFusion analytics core, internal API, and gRPC transport adapter.
//!
//! In-process consumers should use [`AnalyticsRuntime`] to access catalog
//! metadata and bounded Arrow query results without protobuf serialization.

pub mod catalog;
pub mod engine;
pub mod error;
pub mod grpc;
pub mod runtime;
mod postgres_provider;

pub use catalog::{AnalyticsColumnMetadata, AnalyticsLinkMetadata, AnalyticsTableMetadata};
pub use engine::{AnalyticsEngine, PreparedAnalyticsQuery};
pub use error::AnalyticsError;
pub use runtime::AnalyticsRuntime;
pub use grpc::AnalyticsServiceImpl;
pub use common::proto::komp_ac::analytics::analytics_service_server::AnalyticsServiceServer;
