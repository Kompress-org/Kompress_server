//! Legal archive: immutable records a profile keeps by law.
//!
//! The working database owns the searchable index and queues each file in
//! the transaction that finalizes it. The paired archive database keeps the
//! full immutable records for all profiles.

mod capability;
pub mod chain;
pub(crate) mod documents;
pub mod grpc;
mod replication;
mod retention;
pub mod service;
pub mod storage;
mod text;

use common::proto::kompress::legal_archive as api;
use tonic::Status;

pub(crate) use capability::LegalArchiveCapability;
pub(crate) use replication::{start_replication, transfer_status};

pub(crate) const ID: &str = "legal_archive";
pub(crate) const TABLE: &str = "legal_archive";

/// What produced a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryKind {
    File,
    Document,
    Xml,
}

impl EntryKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Document => "document",
            Self::Xml => "xml",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "file" => Ok(Self::File),
            "document" => Ok(Self::Document),
            "xml" => Ok(Self::Xml),
            other => Err(crate::error::data_loss(format!(
                "unknown legal archive kind '{other}'"
            ))),
        }
    }

    /// `None` for unspecified, which filters nothing.
    pub(crate) fn from_proto(value: i32) -> Result<Option<Self>, Status> {
        match api::EntryKind::try_from(value) {
            Ok(api::EntryKind::Unspecified) => Ok(None),
            Ok(api::EntryKind::File) => Ok(Some(Self::File)),
            Ok(api::EntryKind::Document) => Ok(Some(Self::Document)),
            Ok(api::EntryKind::Xml) => Ok(Some(Self::Xml)),
            Err(_) => Err(invalid_entry(format!("unknown kind {value}"))),
        }
    }

    pub(crate) fn to_proto(self) -> api::EntryKind {
        match self {
            Self::File => api::EntryKind::File,
            Self::Document => api::EntryKind::Document,
            Self::Xml => api::EntryKind::Xml,
        }
    }
}

fn archive_read_error(error: sqlx::Error) -> Status {
    let unavailable = match &error {
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::PoolClosed
        | sqlx::Error::PoolTimedOut | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Database(db) => db.code().is_some_and(|code| {
            code.starts_with("08") || matches!(code.as_ref(), "57P01" | "57P02" | "57P03" | "3D000")
        }),
        _ => false,
    };
    if unavailable {
        crate::error::unavailable(error)
    } else {
        crate::error::internal(error)
    }
}

fn invalid_entry(detail: impl Into<String>) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-2a9d6f4c8e17",
        &[("v0", detail.into())],
    )
}

#[cfg(test)]
mod tests;
