//! Legal archive: immutable records a profile keeps by law.
//!
//! One table for every kind of record (issued documents, exchanged XML,
//! files), owned by a profile through `schema_id` and searchable as the
//! `legal_archive` catalog table. Other modules call [`service::store_on`] to keep
//! finalized artifacts in the same transaction.

mod capability;
pub mod chain;
pub(crate) mod documents;
pub mod grpc;
mod retention;
pub mod service;
pub mod storage;
mod text;

use common::proto::kompress::legal_archive as api;
use tonic::Status;

pub(crate) use capability::LegalArchiveCapability;

pub(crate) const ID: &str = "legal_archive";
pub(crate) const TABLE: &str = "legal_archive";

/// What produced a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr)]
pub(crate) enum EntryKind {
    #[strum(serialize = "file")]
    File,
    #[strum(serialize = "document")]
    Document,
    #[strum(serialize = "xml")]
    Xml,
}

impl EntryKind {
    pub(crate) fn as_str(self) -> &'static str {
        self.into()
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        value
            .parse()
            .map_err(|_| crate::error::data_loss(format!("unknown legal archive kind '{value}'")))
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

fn invalid_entry(detail: impl Into<String>) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-2a9d6f4c8e17",
        &[("v0", detail.into())],
    )
}

#[cfg(test)]
mod tests;
