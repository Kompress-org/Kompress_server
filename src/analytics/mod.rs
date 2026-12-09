//! DataFusion analytics core, internal API, and gRPC transport adapter.
//!
//! In-process consumers should use [`AnalyticsRuntime`] to access catalog
//! metadata and bounded Arrow query results without protobuf serialization.

pub mod catalog;
pub mod engine;
pub mod error;
pub mod grpc;
mod labelled_table;
pub(crate) mod money;
mod postgres_provider;
pub mod runtime;

pub use catalog::{AnalyticsColumnMetadata, AnalyticsLinkMetadata, AnalyticsTableMetadata};
pub use common::proto::kompress::analytics::analytics_service_server::AnalyticsServiceServer;
pub use engine::{AnalyticsEngine, PreparedAnalyticsQuery};
pub use error::AnalyticsError;
pub use grpc::AnalyticsServiceImpl;
pub use runtime::AnalyticsRuntime;
