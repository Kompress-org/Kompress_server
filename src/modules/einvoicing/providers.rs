//! Access point presets. SAPI sending also requires validation without
//! dispatch on the configured provider, as documented by MRP.

use common::proto::kompress::einvoicing as api;

use super::protocol::Protocol;

struct Known {
    name: &'static str,
    protocol: Protocol,
    endpoint: &'static str,
    documentation_url: &'static str,
    description: &'static str,
    test: Option<(&'static str, &'static str, &'static str)>,
}

const KNOWN: &[Known] = &[
    Known {
        name: "iPoštár",
        protocol: Protocol::Ipostar,
        endpoint: digital_postman::IPOSTAR_ENDPOINT,
        documentation_url: "https://ipostar.app/vyvojari",
        description: "",
        test: None,
    },
    Known {
        name: "SAPI-SK test service",
        protocol: Protocol::SapiSk,
        endpoint: "https://www.sapi-sk.sk/sapi",
        documentation_url: "https://www.sapi-sk.sk",
        description: "The standard's public test service. Use sample documents only. Sending requires provider validation support.",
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
        description: "Create a separate SAPI client for Kompress in your company's MRP portal.",
        test: None,
    },
    Known {
        name: "eFaktura.sk",
        protocol: Protocol::SapiSk,
        endpoint: "https://api.efaktura.sk/sapi",
        documentation_url: "https://developers.efaktura.sk/docs/sapi-overview",
        description: "Credentials come from the provider's application.",
        test: None,
    },
    Known {
        name: "ePošťák",
        protocol: Protocol::SapiSk,
        endpoint: "https://epostak.sk/sapi/v1",
        documentation_url: "https://epostak.sk/api/docs",
        description: "Credentials come from the provider; it also issues sandbox ones.",
        test: None,
    },
    Known {
        name: "Fakturix",
        protocol: Protocol::SapiSk,
        endpoint: "https://api.fakturix.sk/api/v1/sapi",
        documentation_url: "https://app.fakturix.sk/api-docs.html",
        description: "Credentials come from the provider.",
        test: None,
    },
];

pub(crate) fn all() -> Vec<api::Provider> {
    KNOWN
        .iter()
        .map(|known| {
            let (client_id, client_secret, participant) = known.test.unwrap_or_default();
            api::Provider {
                name: known.name.into(),
                protocol: known.protocol.to_proto() as i32,
                endpoint: known.endpoint.into(),
                documentation_url: known.documentation_url.into(),
                description: if known.protocol == Protocol::Ipostar {
                    crate::i18n::text("server-postman-ipostar")
                } else {
                    known.description.into()
                },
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
