//! Access point presets. SAPI sending also requires validation without
//! dispatch on the configured provider, as documented by MRP.

use common::proto::kompress::einvoicing as api;

use super::protocol::Protocol;

struct Known {
    name: &'static str,
    protocol: Protocol,
    endpoint: &'static str,
    documentation_url: &'static str,
    description_key: &'static str,
    test: Option<(&'static str, &'static str, &'static str)>,
}

const KNOWN: &[Known] = &[
    Known {
        name: "iPoštár",
        protocol: Protocol::Ipostar,
        endpoint: digital_postman::IPOSTAR_ENDPOINT,
        documentation_url: "https://ipostar.app/vyvojari",
        description_key: "server-postman-ipostar",
        test: None,
    },
    Known {
        name: "SAPI-SK",
        protocol: Protocol::SapiSk,
        endpoint: "https://www.sapi-sk.sk/sapi",
        documentation_url: "https://www.sapi-sk.sk",
        description_key: "server-postman-sapi-help",
        test: Some((
            "demo_swagger_client",
            "demo_secret_swagger_12345",
            "0245:1234567890",
        )),
    },
    Known {
        name: "MRP Digitálny poštár",
        protocol: Protocol::SapiSk,
        endpoint: "https://ap.mrp.sk/sapi",
        documentation_url: "https://test.ap.mrp.sk/manual/integrators/",
        description_key: "server-postman-mrp-help",
        test: None,
    },
    Known {
        name: "eFaktura.sk",
        protocol: Protocol::SapiSk,
        endpoint: "https://api.efaktura.sk/sapi",
        documentation_url: "https://developers.efaktura.sk/docs/sapi-overview",
        description_key: "server-postman-app-help",
        test: None,
    },
    Known {
        name: "ePošťák",
        protocol: Protocol::SapiSk,
        endpoint: "https://epostak.sk/sapi/v1",
        documentation_url: "https://epostak.sk/api/docs",
        description_key: "server-postman-test-help",
        test: None,
    },
    Known {
        name: "Fakturix",
        protocol: Protocol::SapiSk,
        endpoint: "https://api.fakturix.sk/api/v1/sapi",
        documentation_url: "https://app.fakturix.sk/api-docs.html",
        description_key: "server-postman-access-help",
        test: None,
    },
];

pub(crate) fn all() -> Vec<api::Provider> {
    KNOWN
        .iter()
        .map(|known| {
            let (client_id, client_secret, participant) = known.test.unwrap_or_default();
            api::Provider {
                name: if known.test.is_some() { crate::i18n::text("server-postman-sapi-test") } else { known.name.into() },
                protocol: known.protocol.to_proto() as i32,
                endpoint: known.endpoint.into(),
                documentation_url: known.documentation_url.into(),
                description: crate::i18n::text(known.description_key),
                capabilities: super::postman::capabilities(known.protocol),
                credential_names: known.protocol.credentials().iter().map(|name| name.to_string()).collect(),
                test_credentials: known
                    .test
                    .map(|_| {
                        [("client_id", client_id), ("client_secret", client_secret)]
                            .into_iter()
                            .map(|(name, value)| (name.to_string(), value.to_string()))
                            .collect()
                    })
                    .unwrap_or_default(),
                test_participant_id: participant.into(),
            }
        })
        .collect()
}
