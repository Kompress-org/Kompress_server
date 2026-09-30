//! Saved-client session lifecycle.
pub mod grpc;
pub mod policy;
pub mod sessions;

#[derive(Clone, Copy, Debug)]
pub struct SessionId(pub uuid::Uuid);

pub mod maintenance;

#[cfg(test)]
mod database_tests;
