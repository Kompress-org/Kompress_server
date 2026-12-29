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
mod checklist;
mod format;
pub mod grpc;
mod local_validation;
mod postman;
pub(crate) use postman::spawn_tracking;
mod presets;
#[cfg(test)]
pub(crate) use presets::warehouse_preset;
mod prepared;
mod printed;
mod protocol;
mod providers;
mod received;
pub(crate) use received::{mapped_fields, supplier_account_allowed};
mod received_files;
mod received_list;
mod review;
pub(crate) mod schema;
mod sending;
mod service;
mod storage;
mod submission;
mod transport;
mod ubl;
mod warehouse;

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
            ("detail", message), ("seconds", seconds.to_string()),
        ]),
        None => message,
    }
}

/// Something wrong with the account or the connection has one meaning
/// everywhere. The rest concerns only what was asked for, with its diagnostic.
fn provider_failed(mut failure: digital_postman::Failure) -> tonic::Status {
    if let Some(problem) = postman::problem::Problem::of(&failure) {
        return problem.into();
    }
    let advice = match failure.http_status {
        404 => Some("server-postman-missing"),
        _ if failure.kind == digital_postman::FailureKind::InvalidResponse => Some("server-postman-unreadable"),
        _ => None,
    };
    if let Some(key) = advice {
        failure.message = crate::i18n::text_args(key, &[("detail", failure.message)]);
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
        &[("detail", retry_message(failure.message, failure.retry_after_seconds))],
    )
}

#[cfg(test)]
pub(crate) use {service::reserve_for_test, storage::{DeliveryStatus, FinishDelivery, finish_delivery}};

#[cfg(test)]
mod tests;
