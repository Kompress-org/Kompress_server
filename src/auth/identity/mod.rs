// src/auth/identity/mod.rs
//
// How a caller proves who they are. Today that is a local password and nothing
// else; the module exists so a second identity source lands beside `password`
// rather than inside the login handler.

pub mod password;

pub use password::{hash_password, verify_password};
