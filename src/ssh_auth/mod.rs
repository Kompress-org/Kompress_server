//! SSH-agent public-key authentication over the existing gRPC transport.
pub(crate) mod flows;
pub mod grpc;
pub(crate) mod service;
pub use service::SshAuth;
#[cfg(test)]
mod tests;

#[cfg(test)]
mod database_tests;
