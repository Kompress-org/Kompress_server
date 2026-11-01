//! Read-only, field-by-field UI guidance. No business records cross this boundary.
mod accounting;
mod authority;
mod errors;
pub mod grpc;
mod guidance;
mod metadata;
mod permission;
mod projections;

/// Records the detail server-side; the client only ever sees the fixed status.
fn internal(detail: impl std::fmt::Display) -> tonic::Status {
    crate::error::internal(detail)
}
fn invalid<E>(_: E) -> tonic::Status {
    tonic::Status::invalid_argument("Invalid assistance request")
}

/// A hidden profile, a hidden table and a missing role all answer this same way.
fn denied() -> tonic::Status {
    tonic::Status::permission_denied("not permitted")
}
