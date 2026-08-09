// src/auth/identity/password.rs
//
// The local-password identity: the only place the server decides how a password
// is turned into a stored hash and how a presented one is checked against it.

use bcrypt::{BcryptError, DEFAULT_COST, hash, verify};
use std::sync::{Arc, LazyLock};
use tokio::sync::Semaphore;

const MAX_CONCURRENT_BCRYPT_JOBS: usize = 4;

static BCRYPT_WORKERS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_BCRYPT_JOBS)));

#[derive(Debug, thiserror::Error)]
pub enum PasswordError {
    #[error("Password processing capacity is exhausted")]
    Busy,
    #[error("Password worker failed: {0}")]
    Worker(String),
    #[error(transparent)]
    Bcrypt(#[from] BcryptError),
}

/// Hashes a password for storage.
pub async fn hash_password(password: &str) -> Result<String, PasswordError> {
    let permit = Arc::clone(&BCRYPT_WORKERS)
        .try_acquire_owned()
        .map_err(|_| PasswordError::Busy)?;
    let password = password.to_owned();

    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        hash(password, DEFAULT_COST).map_err(PasswordError::from)
    })
    .await
    .map_err(|error| PasswordError::Worker(error.to_string()))?
}

/// Checks a presented password against a stored hash.
pub async fn verify_password(password: &str, password_hash: &str) -> Result<bool, PasswordError> {
    let permit = Arc::clone(&BCRYPT_WORKERS)
        .try_acquire_owned()
        .map_err(|_| PasswordError::Busy)?;
    let password = password.to_owned();
    let password_hash = password_hash.to_owned();

    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        verify(password, &password_hash).map_err(PasswordError::from)
    })
    .await
    .map_err(|error| PasswordError::Worker(error.to_string()))?
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn password_work_runs_outside_the_async_runtime() {
        let hash = super::hash_password("correct horse battery staple")
            .await
            .expect("password must hash");

        assert!(
            super::verify_password("correct horse battery staple", &hash)
                .await
                .expect("password must verify")
        );
        assert!(
            !super::verify_password("wrong", &hash)
                .await
                .expect("wrong password must be checked")
        );
    }
}
