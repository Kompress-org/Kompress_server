//! Structured document exchange (eFaktúra, Peppol and the like).
//!
//! Three generic pieces, none of which knows a particular format:
//! - a format: the root element a document must have and rules on places in
//!   it (required, allowed values), plus an optional sending deadline;
//! - a channel: one profile's XML mapping, sent in a format to an HTTP
//!   endpoint;
//! - deliveries: what each send returned.
//!
//! The document itself comes from the XML module. Ready setups ship as
//! profile blueprints in `presets/`.

mod blueprint;
mod capability;
mod format;
pub mod grpc;
mod presets;
mod service;
mod storage;
mod transport;

pub(crate) use capability::EinvoicingCapability;

pub(crate) const ID: &str = "einvoicing";

fn invalid_format(detail: impl Into<String>) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-4d7a2c9e1b58",
        &[("v0", detail.into())],
    )
}

fn invalid_channel(detail: impl Into<String>) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        "server-template-6e1f3b8d2a47",
        &[("v0", detail.into())],
    )
}

fn format_not_found(name: &str) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-template-9b2c5e7a4d13",
        &[("v0", name.to_string())],
    )
}

fn channel_not_found(name: &str) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::NotFound,
        "server-template-1f8e4a6c3b92",
        &[("v0", name.to_string())],
    )
}

#[cfg(test)]
mod tests;
