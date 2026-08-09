// src/auth/identity/password.rs
//
// The local-password identity: the only place the server decides how a password
// is turned into a stored hash and how a presented one is checked against it.

use bcrypt::{BcryptError, DEFAULT_COST, hash, verify};

/// Hashes a password for storage.
pub fn hash_password(password: &str) -> Result<String, BcryptError> {
    hash(password, DEFAULT_COST)
}

/// Checks a presented password against a stored hash.
pub fn verify_password(password: &str, password_hash: &str) -> Result<bool, BcryptError> {
    verify(password, password_hash)
}
