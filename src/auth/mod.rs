// src/auth/mod.rs
//
// Laid out by concept rather than by layer, so each directory owns one thing
// end to end and `handlers` stays the thin gRPC edge that composes them:
//
//   error       the module's error type
//   models      request DTOs
//   audit       the append-only record of what was attempted and by whom
//   identity    how a caller proves who they are
//   jwt         minting and verifying access tokens
//   sessions    revoking tokens that have already been handed out
//   middleware  the tower layer that turns a token into request state
//   rbac        what an authenticated caller is allowed to do
//   handlers    feature operations used by the transport adapter
//   grpc        the gRPC transport adapter

pub mod audit;
pub mod error;
pub mod grpc;
pub mod handlers;
pub mod identity;
pub mod jwt;
pub mod middleware;
pub mod models;
pub mod rbac;
pub mod sessions;
pub mod security_policy;
pub mod totp;
