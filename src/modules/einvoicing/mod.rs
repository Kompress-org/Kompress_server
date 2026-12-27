//! Structured document exchange (eFaktúra, Peppol and the like).
//!
//! Three generic pieces, none of which knows a particular format:
//! - a format: the root element a document must have and rules on places in
//!   it (required, allowed values), plus an optional sending deadline;
//! - a channel: one profile's XML mapping, sent in a format to an endpoint
//!   through a Digital Postman provider;
//! - deliveries: what each send returned; received documents: what came in.
//!
//! The document itself comes from the XML module. Ready setups ship as
//! profile blueprints in `presets/`.

mod answers;
pub(crate) mod archive;
mod blueprint;
mod capability;
mod format;
pub mod grpc;
mod local_validation;
mod postman;
pub(crate) use postman::spawn_tracking;
mod presets;
mod protocol;
mod providers;
mod received;
mod review;
pub(crate) mod schema;
mod service;
mod storage;
mod transport;
mod ubl;

pub(crate) use capability::EinvoicingCapability;
use local_validation::LocalValidators;
pub(crate) use storage::{DeliveryHold, delivery_hold, record_delivery};

pub(crate) const ID: &str = "einvoicing";

/// Received documents, readable like a table. Its grants decide who reads
/// the inbox (`read`) and receives into it (`import`).
pub(crate) const RECEIVED_TABLE: &str = "e_inbox";

// Validation reports require named fields. Serde structs also accept positional
// arrays by default. Forward only maps, retaining Serde's duplicate-field checks.
struct JsonObject<T>(T);

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
            type Value = JsonObject<T>;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(JsonObject)
            }
        }
        input.deserialize_map(ObjectVisitor(std::marker::PhantomData))
    }
}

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

fn credential_missing(name: &str) -> tonic::Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-template-2c7e5a9d1f40",
        &[("v0", name.to_string())],
    )
}

fn retry_message(message: String, seconds: Option<u64>) -> String {
    match seconds {
        Some(seconds) => crate::i18n::text_args("server-postman-retry", &[
            ("message", message), ("seconds", seconds.to_string()),
        ]),
        None => message,
    }
}

/// Add account guidance to the provider's sanitized explanation. Keep the
/// original diagnostic, translation metadata, retry status and wait time.
fn provider_failed(mut failure: digital_postman::Failure) -> tonic::Status {
    let advice = match failure.http_status {
        401 => Some("The postman rejected the key. Ask a manager to reconnect it."),
        402 => Some("Credit has run out. Top up the account before sending."),
        403 => Some("The provider denied access. Ask the account owner to check the key’s permissions and plan."),
        404 => Some("The postman could not find this document. Check the selected file and account permissions."),
        429 => Some("The provider’s limit was reached. Wait before trying again."),
        500..=599 => Some("The postman is unavailable. Try again later."),
        _ if failure.kind == digital_postman::FailureKind::InvalidResponse => Some("The postman returned an unreadable answer. Try again later."),
        _ if failure.kind == digital_postman::FailureKind::Unavailable => Some("The postman did not answer. Check the connection and try again."),
        _ => None,
    };
    if let Some(message) = advice {
        failure.message = format!("{message} ({})", failure.message);
    }
    provider_status(failure)
}

/// The access point did not do what was asked.
fn provider_status(failure: digital_postman::Failure) -> tonic::Status {
    if failure.kind == digital_postman::FailureKind::AccountMismatch {
        return crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-account");
    }
    crate::i18n::status_args(
        if failure.retryable {
            tonic::Code::Unavailable
        } else {
            tonic::Code::FailedPrecondition
        },
        "server-template-7d4b1e8a3c62",
        &[("v0", retry_message(failure.message, failure.retry_after_seconds))],
    )
}

#[cfg(test)]
pub(crate) use {service::reserve_for_test, storage::{DeliveryStatus, FinishDelivery, finish_delivery}};

#[cfg(test)]
mod tests;
