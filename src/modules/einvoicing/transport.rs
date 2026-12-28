use super::storage::DeliveryStatus;

const RESPONSE_LIMIT: usize = 4000;

pub(crate) struct Outcome {
    pub status: DeliveryStatus,
    pub http_status: i32,
    pub response: String,
    /// The endpoint's id of the document, when it gives one.
    pub provider_document_id: String,
    pub(super) tracking: Option<super::postman::Summary>,
    pub(super) submission: super::submission::Submission,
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
