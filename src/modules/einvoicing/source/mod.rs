//! Outgoing invoices from a profile's own records.
//!
//! An invoice source says how the records of one table become invoices: which
//! child table holds the lines, and which constant or column fills each field.
//! A record is read into a draft, `invoice-calculation` computes its amounts,
//! and the result is saved as ordinary rows of the invoice tables. What
//! happens to an invoice afterwards does not depend on where it came from.

mod blueprint;
mod draft;
mod fields;
mod mapping;
mod read;
pub(super) mod service;
mod storage;
mod write;

pub(super) use blueprint::{PortableSource, apply, capture, dependencies, export, validate_tables};
pub(super) use storage::{exist, used_columns, uses_table};

fn invalid_source(detail: impl Into<String>) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-invoice-source-invalid",
        &[("v0", detail.into())],
    )
}

fn source_not_found(table: &str) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-invoice-source-missing",
        &[("v0", table.trim().to_owned())],
    )
}

#[cfg(test)]
mod tests;
