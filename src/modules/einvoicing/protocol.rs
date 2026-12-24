//! The protocols a channel talks to its endpoint in.

use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

use super::invalid_channel;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Protocol {
    /// SAPI-SK 1.0.
    SapiSk,
    Ipostar,
}

impl Protocol {
    pub(crate) fn from_proto(value: i32) -> Result<Self, Status> {
        match api::Protocol::try_from(value) {
            Ok(api::Protocol::SapiSk) => Ok(Self::SapiSk),
            Ok(api::Protocol::Ipostar) => Ok(Self::Ipostar),
            _ => Err(invalid_channel("choose the protocol the endpoint speaks")),
        }
    }

    pub(crate) fn to_proto(self) -> api::Protocol {
        match self {
            Self::SapiSk => api::Protocol::SapiSk,
            Self::Ipostar => api::Protocol::Ipostar,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::SapiSk => "sapi_sk",
            Self::Ipostar => "ipostar",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "sapi_sk" => Ok(Self::SapiSk),
            "ipostar" => Ok(Self::Ipostar),
            other => Err(crate::error::internal(format!(
                "unknown channel protocol '{other}'"
            ))),
        }
    }

    /// The credentials the protocol signs in with.
    pub(crate) fn credentials(self) -> &'static [&'static str] {
        match self {
            Self::SapiSk => &["client_id", "client_secret"],
            Self::Ipostar => &["api_key"],
        }
    }

    pub(super) fn postman(self) -> digital_postman::Kind {
        match self {
            Self::SapiSk => digital_postman::Kind::SapiSk,
            Self::Ipostar => digital_postman::Kind::Ipostar,
        }
    }
}
