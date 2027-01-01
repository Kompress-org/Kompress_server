// src/auth/identity/mod.rs
//
// How a caller proves who they are. Today that is a local password and nothing
// else; the module exists so a second identity source lands beside `password`
// rather than inside the login handler.

pub mod password;
pub mod rate_limit;

pub use password::{PasswordError, check_password_length, hash_password, verify_password};
