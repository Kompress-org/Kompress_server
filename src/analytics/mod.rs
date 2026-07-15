//! DataFusion analytics core and its gRPC transport adapter.
//!
//! The engine's Arrow stream is the intended boundary for future in-process
//! consumers. See `docs/analytics_internal_api.md` for the documentation-only
//! design marker; no separate internal facade is implemented yet.

pub mod catalog;
pub mod engine;
pub mod service;

pub use engine::AnalyticsEngine;
pub use service::AnalyticsServiceImpl;
