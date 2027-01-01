// src/auth/identity/password.rs
//
// The local-password identity: the only place the server decides how a password
// is turned into a stored hash and how a presented one is checked against it.

use bcrypt::{BcryptError, DEFAULT_COST, non_truncating_hash, non_truncating_verify};
use common::password::MAX_PASSWORD_BYTES;
use std::sync::{Arc, LazyLock};
use tokio::sync::Semaphore;

const MAX_CONCURRENT_BCRYPT_JOBS: usize = 4;

static BCRYPT_WORKERS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_BCRYPT_JOBS)));

#[derive(Debug, thiserror::Error)]
pub enum PasswordError {
    #[error("Password is too long")]
    TooLong,
    #[error("Password processing capacity is exhausted")]
    Busy,
    #[error("Password worker failed: {0}")]
    Worker(String),
    #[error(transparent)]
    Bcrypt(#[from] BcryptError),
}

/// Refuses a password that bcrypt could only use cut short.
pub fn check_password_length(password: &str) -> Result<(), PasswordError> {
    if password.len() > MAX_PASSWORD_BYTES {
        return Err(PasswordError::TooLong);
    }
    Ok(())
}

/// Hashes a password for storage.
pub async fn hash_password(password: &str) -> Result<String, PasswordError> {
    check_password_length(password)?;
    let permit = Arc::clone(&BCRYPT_WORKERS)
        .try_acquire_owned()
        .map_err(|_| PasswordError::Busy)?;
    let password = password.to_owned();

    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        non_truncating_hash(password, DEFAULT_COST).map_err(PasswordError::from)
    })
    .await
    .map_err(|error| PasswordError::Worker(error.to_string()))?
}

/// Checks a presented password against a stored hash.
pub async fn verify_password(password: &str, password_hash: &str) -> Result<bool, PasswordError> {
    check_password_length(password)?;
    let permit = Arc::clone(&BCRYPT_WORKERS)
        .try_acquire_owned()
        .map_err(|_| PasswordError::Busy)?;
    let password = password.to_owned();
    let password_hash = password_hash.to_owned();

    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        non_truncating_verify(password, &password_hash).map_err(PasswordError::from)
    })
    .await
    .map_err(|error| PasswordError::Worker(error.to_string()))?
}

#[cfg(test)]
mod tests {
    use super::{MAX_PASSWORD_BYTES, PasswordError, hash_password, verify_password};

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

    #[tokio::test]
    async fn every_byte_of_the_longest_password_counts() {
        // 36 characters, but 71 bytes.
        let longest = "č".repeat(35) + "a";
        assert_eq!(longest.len(), MAX_PASSWORD_BYTES);
        let hash = hash_password(&longest).await.unwrap();

        assert!(verify_password(&longest, &hash).await.unwrap());
        let other_end = "č".repeat(35) + "b";
        assert!(!verify_password(&other_end, &hash).await.unwrap());
    }

    #[tokio::test]
    async fn a_longer_password_is_refused_instead_of_cut() {
        // 36 characters as well, but one byte over the limit.
        for too_long in ["č".repeat(36), "a".repeat(MAX_PASSWORD_BYTES + 1)] {
            assert!(matches!(
                hash_password(&too_long).await,
                Err(PasswordError::TooLong)
            ));
            // The hash of a password that used to be cut accepts nothing now.
            let cut = bcrypt::hash(&too_long, 4).unwrap();
            assert!(matches!(
                verify_password(&too_long, &cut).await,
                Err(PasswordError::TooLong)
            ));
        }
    }
}
