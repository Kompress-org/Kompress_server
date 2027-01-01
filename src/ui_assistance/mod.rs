//! Read-only, field-by-field UI guidance. No business records cross this boundary.
mod accounting;
mod authority;
mod errors;
pub mod grpc;
mod guidance;
mod metadata;
mod permission;
mod projections;

use crate::error::internal;

fn invalid<E>(_: E) -> tonic::Status {
    crate::i18n::status(tonic::Code::InvalidArgument, "server-e93704aa225b")
}

/// A hidden profile, a hidden table and a missing role all answer this same way.
fn denied() -> tonic::Status {
    crate::i18n::status(tonic::Code::PermissionDenied, "server-fef6a4441821")
}
