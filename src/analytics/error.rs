use thiserror::Error;

/// Transport-neutral failures produced by the internal analytics API.
///
/// Transports such as gRPC are responsible for mapping these failures to their
/// own status representation. Internal callers can handle them directly and
/// do not need a dependency on generated protobuf services.
#[derive(Debug, Error)]
pub enum AnalyticsError {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    PermissionDenied(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    DeadlineExceeded(String),
    #[error("{0}")]
    Internal(String),
    /// A lookup in the catalog failed. It is recorded already, and its status
    /// says whether somebody else was in the way.
    #[error(transparent)]
    Lookup(tonic::Status),
}
