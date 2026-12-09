//! The protocols a channel talks to its endpoint in.

use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::invalid_channel;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Protocol {
    /// The XML is POSTed as is.
    HttpPost,
    /// SAPI-SK 1.0.
    SapiSk,
}

impl Protocol {
    pub(crate) fn from_proto(value: i32) -> Result<Self, Status> {
        match api::Protocol::try_from(value) {
            Ok(api::Protocol::HttpPost) => Ok(Self::HttpPost),
            Ok(api::Protocol::SapiSk) => Ok(Self::SapiSk),
            _ => Err(invalid_channel("choose the protocol the endpoint speaks")),
        }
    }

    pub(crate) fn to_proto(self) -> api::Protocol {
        match self {
            Self::HttpPost => api::Protocol::HttpPost,
            Self::SapiSk => api::Protocol::SapiSk,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::HttpPost => "http_post",
            Self::SapiSk => "sapi_sk",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "http_post" => Ok(Self::HttpPost),
            "sapi_sk" => Ok(Self::SapiSk),
            other => Err(crate::error::internal(format!(
                "unknown channel protocol '{other}'"
            ))),
        }
    }

    /// The credentials the protocol signs in with.
    pub(crate) fn credentials(self) -> &'static [&'static str] {
        match self {
            Self::HttpPost => &[],
            Self::SapiSk => &["client_id", "client_secret"],
        }
    }

    pub(crate) fn receives(self) -> bool {
        match self {
            Self::HttpPost => false,
            Self::SapiSk => true,
        }
    }
}
