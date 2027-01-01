//! A database error for tests, with its SQLSTATE apart from its words.

use std::borrow::Cow;
use std::error::Error;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct FakeDatabaseError {
    code: &'static str,
    message: &'static str,
}

impl sqlx::error::DatabaseError for FakeDatabaseError {
    fn message(&self) -> &str {
        self.message
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        Some(self.code.into())
    }

    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

pub(crate) fn database_error(code: &'static str, message: &'static str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(FakeDatabaseError { code, message }))
}
