//! Generic XML exchange for table data.
//!
//! A mapping ties columns to places in a document (`cbc:ID`,
//! `cac:InvoiceLine/cbc:InvoicedQuantity/@unitCode`). The same mapping exports
//! a record with its child rows and imports a document back into rows through
//! the ordinary table-data path. A sample document can also create the tables
//! and the mapping in one step. Nothing here knows about any particular
//! format; formats such as UBL invoices are mappings.

mod blueprint;
mod capability;
mod data;
pub mod grpc;
mod imports;
pub(crate) use imports::restrict_links;
pub(crate) use links::UnfilledLink;
mod infer;
mod links;
mod mapping;
pub(crate) mod path;
mod read;
pub(crate) mod service;
mod storage;
mod template;
mod write;

pub(crate) use capability::XmlCapability;
pub(crate) use data::{Writer, source_rows};
pub(crate) use read::{
    Conformance, Declarations, MAX_DOCUMENT_BYTES, Namespaces, Rules, XmlElement, XmlError, parse,
    parse_with,
};

pub(crate) const ID: &str = "xml";

pub(crate) fn invalid_mapping(detail: impl Into<String>) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-7b1e0c9a4d21",
        &[("v0", detail.into())],
    )
}

pub(crate) fn invalid_document(detail: impl Into<String>) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-3f6a8d2c5e90",
        &[("v0", detail.into())],
    )
}

#[cfg(test)]
pub(crate) mod tests;
