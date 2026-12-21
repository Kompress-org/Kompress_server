//! Posts a document to a channel's endpoint as is.

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use super::storage::DeliveryStatus;

const RESPONSE_LIMIT: usize = 4000;

pub(crate) struct Outcome {
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub response: String,
    /// The endpoint's id of the document, when it gives one.
    pub provider_document_id: String,
    pub(super) tracking: Option<super::postman::Summary>,
}

pub(super) fn client_builder() -> reqwest::ClientBuilder {
    // A whole request may take long: a document of up to 100 MiB has to
    // fit through a slow line.
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .timeout(Duration::from_secs(600))
}

fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| client_builder().build().expect("an HTTP client with a timeout builds"))
}

pub(crate) fn truncate(mut text: String) -> String {
    if text.len() > RESPONSE_LIMIT {
        let mut end = RESPONSE_LIMIT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

/// Posts `xml`. Every answer is an outcome; only the caller decides what a
/// failed delivery means.
pub(crate) async fn post(
    endpoint: &str,
    headers: &BTreeMap<String, String>,
    xml: String,
) -> Outcome {
    let mut request = client()
        .post(endpoint)
        .header(reqwest::header::CONTENT_TYPE, "application/xml");
    for (name, value) in headers {
        request = request.header(name, value);
    }
    match request.body(xml).send().await {
        Ok(response) => {
            let http_status = response.status();
            let body = response.text().await.unwrap_or_default();
            Outcome {
                // 4xx: the receiver refused this document; 5xx: try again.
                status: if http_status.is_success() {
                    DeliveryStatus::Accepted
                } else if http_status.is_client_error() {
                    DeliveryStatus::Rejected
                } else {
                    DeliveryStatus::Failed
                },
                http_status: i32::from(http_status.as_u16()),
                response: truncate(body),
                provider_document_id: String::new(),
                tracking: None,
            }
        }
        Err(error) => Outcome {
            status: DeliveryStatus::Failed,
            http_status: 0,
            response: truncate(error.to_string()),
            provider_document_id: String::new(),
            tracking: None,
        },
    }
}
