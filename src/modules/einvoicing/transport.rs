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
