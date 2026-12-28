use std::sync::OnceLock;
use std::time::Duration;

use reqwest::StatusCode;
use serde_json::Value;

use crate::{DeliveryStatus, Outcome};

pub(crate) const MAX_CONTROL_RESPONSE: usize = 1024 * 1024;

// Even a same-origin redirect could replay credentials or an invoice.
pub(crate) fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(600))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the document transport client builds")
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureKind {
    Configuration,
    Unsupported,
    /// No answer arrived. Whatever was sent may still have been taken.
    Unavailable,
    /// This program keeps a pause the provider asked for. Nothing left.
    Paused,
    Http,
    InvalidResponse,
    InvalidReport,
    InvalidEnvelope,
    Checksum,
    TooLarge,
    AccountMismatch,
}

#[derive(Debug)]
pub struct Failure {
    pub kind: FailureKind,
    /// Zero if no usable response was received.
    pub http_status: i32,
    pub message: String,
    pub retryable: bool,
    pub retry_after_seconds: Option<u64>,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Failure {}

impl Failure {
    fn new(kind: FailureKind, message: &str) -> Self {
        Self {
            kind,
            message: message.into(),
            http_status: 0,
            retryable: false,
            retry_after_seconds: None,
        }
    }

    pub(crate) fn local(message: &str) -> Self {
        Self::new(FailureKind::Configuration, message)
    }
    pub(crate) fn unsupported() -> Self {
        Self::new(FailureKind::Unsupported, "Unsupported provider operation")
    }
    pub(crate) fn invalid_report() -> Self {
        Self::new(FailureKind::InvalidReport, "Invalid validation report")
    }
    pub(crate) fn invalid_response() -> Self {
        Self::new(FailureKind::InvalidResponse, "Invalid provider response")
    }
    pub(crate) fn invalid_envelope() -> Self {
        Self::new(FailureKind::InvalidEnvelope, "Invalid document envelope")
    }
    pub(crate) fn too_large() -> Self {
        Self::new(
            FailureKind::TooLarge,
            "Provider response exceeds the size limit",
        )
    }
    pub(crate) fn checksum() -> Self {
        Self::new(FailureKind::Checksum, "Invoice checksum mismatch")
    }
    pub(crate) fn account_mismatch() -> Self {
        Self::new(
            FailureKind::AccountMismatch,
            "The provider account does not match the channel participant",
        )
    }

    pub(crate) fn unavailable() -> Self {
        Self {
            retryable: true,
            ..Self::new(FailureKind::Unavailable, "Provider unavailable")
        }
    }

    pub(crate) fn paused(seconds: u64) -> Self {
        Self {
            retryable: true,
            retry_after_seconds: Some(seconds),
            ..Self::new(FailureKind::Paused, "The provider asked for a pause")
        }
    }

    // reqwest errors may carry a URL, query parameters and other secrets.
    pub(crate) fn unreachable(_: reqwest::Error) -> Self {
        Self::unavailable()
    }

    /// Never expose arbitrary upstream error text, access tokens or XML.
    pub(crate) fn answered(status: StatusCode, body: &str) -> Self {
        let value = serde_json::from_str::<Value>(body).unwrap_or_default();
        let error = &value["error"];
        let code = error["code"].as_str().filter(|code| {
            code.starts_with("SAPI-")
                && code.len() <= 48
                && code
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'-')
        });
        Self::http(status, code, error["retryable"].as_bool(), None)
    }

    pub(crate) fn http(
        status: StatusCode,
        code: Option<&str>,
        retryable: Option<bool>,
        retry_after_seconds: Option<u64>,
    ) -> Self {
        Self {
            kind: FailureKind::Http,
            http_status: i32::from(status.as_u16()),
            message: match code {
                Some(code) => format!("HTTP {}: {code}", status.as_u16()),
                None => format!("HTTP {}", status.as_u16()),
            },
            retryable: retryable.unwrap_or(
                status.is_server_error()
                    || matches!(
                        status,
                        StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
                    ),
            ),
            retry_after_seconds,
        }
    }

    pub(crate) fn outcome(self) -> Outcome {
        let status = if self.retryable {
            DeliveryStatus::Failed
        } else if self.http_status == 0 && self.kind != FailureKind::Configuration
            || (300..400).contains(&self.http_status)
        {
            DeliveryStatus::Unconfirmed
        } else {
            DeliveryStatus::Rejected
        };
        Outcome {
            retry_after_seconds: self.retry_after_seconds,
            ..Outcome::new(status, self.http_status, self.message)
        }
    }
}

// Lossy decoding would change the original XML before its digest is recorded.
pub(crate) fn inbox_body(bytes: Vec<u8>) -> Result<String, Failure> {
    String::from_utf8(bytes).map_err(|_| Failure::invalid_response())
}

pub(crate) async fn bounded_body(response: reqwest::Response, limit: usize) -> Result<String, Failure> {
    inbox_body(bounded_bytes(response, limit).await?)
}

pub(crate) async fn bounded_bytes(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, Failure> {
    if response
        .content_length()
        .is_some_and(|size| size > limit as u64)
    {
        return Err(Failure::too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(Failure::unreachable)? {
        if chunk.len() > limit - bytes.len() {
            return Err(Failure::too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Object(object) => object
            .iter()
            .any(|(key, value)| key.contains('\0') || contains_nul(value)),
        Value::Array(values) => values.iter().any(contains_nul),
        _ => false,
    }
}

// Serde also accepts {"WARNING":null} for a unit variant. The provider
// contracts require string tokens for decisions and states.
pub(crate) fn enum_string<'de, D, T>(input: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let token = <String as serde::Deserialize>::deserialize(input)?;
    T::deserialize(serde::de::value::StringDeserializer::<D::Error>::new(token))
}

pub(crate) fn optional_enum_string<'de, D, T>(input: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let token = <Option<String> as serde::Deserialize>::deserialize(input)?;
    token
        .map(|token| T::deserialize(serde::de::value::StringDeserializer::<D::Error>::new(token)))
        .transpose()
}

/// Keeps a field that says null apart from one that is missing.
pub(crate) fn told_enum_string<'de, D, T>(input: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    optional_enum_string(input).map(Some)
}

// Validation reports require named fields. Serde structs also accept positional
// arrays by default. Forward only maps, retaining Serde's duplicate-field checks.
pub(crate) struct JsonObject<T>(pub(crate) T);

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for JsonObject<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: serde::Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
            type Value = JsonObject<T>;

            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(JsonObject)
            }
        }
        input.deserialize_map(ObjectVisitor(std::marker::PhantomData))
    }
}
