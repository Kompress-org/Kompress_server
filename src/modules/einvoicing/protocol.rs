//! The protocols a channel talks to its endpoint in.

use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use tonic::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[derive(strum::EnumString, strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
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
            _ => Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-protocol")),
        }
    }

    pub(crate) fn to_proto(self) -> api::Protocol {
        match self {
            Self::SapiSk => api::Protocol::SapiSk,
            Self::Ipostar => api::Protocol::Ipostar,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        self.into()
    }

    pub(crate) fn parse(value: &str) -> Result<Self, Status> {
        value
            .parse()
            .map_err(|_| crate::error::internal(format!("unknown channel protocol '{value}'")))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocols_keep_their_stored_names() {
        for (protocol, name) in [(Protocol::SapiSk, "sapi_sk"), (Protocol::Ipostar, "ipostar")] {
            assert_eq!(protocol.as_str(), name);
            assert_eq!(Protocol::parse(name).unwrap(), protocol);
            assert_eq!(serde_json::to_value(protocol).unwrap(), name);
        }
        assert!(Protocol::parse("SapiSk").is_err());
    }
}
