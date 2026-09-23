//! Local passkey enrollment, authentication, and operation-bound fresh authentication.
pub mod config;
mod flows;
pub mod grpc;
pub mod proofs;
mod service;
pub use service::Passkeys;

#[cfg(test)]
mod database_tests;
