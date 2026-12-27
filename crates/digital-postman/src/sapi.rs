//! SAPI-SK 1.0, the Slovak standard interface between software and a Peppol
//! access point (https://www.sapi-sk.sk). Every provider implementing it is
//! reached the same way: OAuth 2.0 client credentials for a short-lived
//! token, then the UBL document in a JSON envelope with its routing.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use reqwest::header::{CONTENT_TYPE, HeaderValue};
use reqwest::{Method, RequestBuilder, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::http::{JsonObject, MAX_CONTROL_RESPONSE, bounded_body, client, contains_nul};
use crate::validation::{Findings, safe_context, validation_metadata};
use crate::{
    DeliveryStatus, Failure, InboxItem, Metadata, Outcome, Page, Severity, Test, ValidationResult,
};
use sha2::{Digest, Sha256};

/// The largest page the receive listing gives.
const PAGE_SIZE: &str = "100";
// Bound the JSON envelope as it arrives, before allocating a decoded XML tree.
const MAX_ENVELOPE: usize = 109 * 1024 * 1024;
/// A token is renewed this long before it expires.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum CallPolicy {
    Submission { deadline: tokio::time::Instant },
    Bounded { limit: usize },
}

impl CallPolicy {
    fn check_deadline(self) -> Result<(), Failure> {
        if let Self::Submission { deadline } = self
            && tokio::time::Instant::now() >= deadline
        {
            return Err(Failure::unavailable());
        }
        Ok(())
    }

    // A late OAuth answer says nothing about acceptance of the document.
    async fn authorize(self, token: impl Future<Output = Result<String, Failure>>) -> Result<String, Failure> {
        self.check_deadline()?;
        let result = token.await;
        self.check_deadline()?;
        result
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

impl Metadata {
    pub fn submission(&self, xml: &str) -> String {
        json!({
            "metadata": self,
            "payload": xml,
            "payloadFormat": "XML",
            "checksum": sha256_hex(xml.as_bytes()),
        })
        .to_string()
    }
}

struct Token {
    value: String,
    expires: Instant,
}

type TokenKey = [u8; 32];

fn json_body(request: RequestBuilder, body: &Value) -> RequestBuilder {
    request
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string())
}
fn received_payload(body: &str) -> Result<(Value, String), Failure> {
    #[derive(Deserialize)]
    enum PayloadFormat {
        #[serde(rename = "XML", alias = "xml", alias = "application/xml")]
        Xml,
    }

    #[derive(Default, Deserialize)]
    enum PayloadEncoding {
        #[default]
        #[serde(rename = "xml", alias = "UTF-8")]
        Xml,
    }

    #[derive(Default, Deserialize)]
    enum ContentStatus {
        #[default]
        #[serde(rename = "AVAILABLE")]
        Available,
    }

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Envelope {
        metadata: Value,
        payload: String,
        payload_format: PayloadFormat,
        #[serde(default)]
        payload_encoding: PayloadEncoding,
        #[serde(default)]
        content_status: ContentStatus,
        #[serde(default, deserialize_with = "present_checksum")]
        checksum: Option<String>,
    }

    // An omitted checksum is allowed. A provided value must be a string.
    fn present_checksum<'de, D: serde::Deserializer<'de>>(
        input: D,
    ) -> Result<Option<String>, D::Error> {
        String::deserialize(input).map(Some)
    }

    let invalid = Failure::invalid_envelope;
    let JsonObject(Envelope {
        metadata,
        payload,
        checksum,
        payload_format: PayloadFormat::Xml,
        payload_encoding: PayloadEncoding::Xml,
        content_status: ContentStatus::Available,
    }) = serde_json::from_str(body).map_err(|_| invalid())?;
    if payload.len() > 100 * 1024 * 1024 {
        return Err(Failure::too_large());
    }
    if payload.is_empty()
        || payload.contains('\0')
        || !metadata.is_object()
        || contains_nul(&metadata)
    {
        return Err(invalid());
    }
    if let Some(expected) = checksum
        && expected != sha256_hex(payload.as_bytes())
    {
        return Err(Failure::checksum());
    }
    Ok((metadata, payload))
}

/// Tokens by base URL and credentials, shared by every request.
fn tokens() -> MutexGuard<'static, HashMap<TokenKey, Token>> {
    static TOKENS: OnceLock<Mutex<HashMap<TokenKey, Token>>> = OnceLock::new();
    TOKENS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum SubmissionStatus {
    Accepted,
    Rejected,
    #[default]
    #[serde(other)]
    Unknown,
}

/// The access point's answer to a send.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendAnswer {
    #[serde(default, deserialize_with = "crate::http::enum_string")]
    status: SubmissionStatus,
    provider_document_id: Option<String>,
    document_id: Option<String>,
}

impl SendAnswer {
    fn outcome(body: &str, invoice_number: &str) -> (DeliveryStatus, String) {
        let Ok(JsonObject(answer)) = serde_json::from_str::<JsonObject<Self>>(body) else {
            return (DeliveryStatus::Unconfirmed, String::new());
        };
        // MRP supplies its own UUID as documentId. Other providers may
        // simply echo the supplier's invoice number in that field.
        let mut id = answer.provider_document_id.unwrap_or_default();
        if id.is_empty()
            && let Some(document_id) = answer.document_id
            && let Ok(document) = Uuid::parse_str(&document_id)
            && !document.is_nil()
            && Uuid::parse_str(invoice_number).ok() != Some(document)
        {
            id = document_id;
        }
        if id.trim().is_empty() || id.contains(char::is_control) {
            id.clear();
        }
        let status = match answer.status {
            SubmissionStatus::Accepted if !id.is_empty() => DeliveryStatus::Accepted,
            SubmissionStatus::Rejected => DeliveryStatus::Rejected,
            _ => DeliveryStatus::Unconfirmed,
        };
        (status, id)
    }
}

fn validation_severity<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Severity, D::Error> {
    match String::deserialize(input)?.as_str() {
        "ERROR" => Ok(Severity::Error),
        "WARNING" => Ok(Severity::Warning),
        _ => Err(serde::de::Error::custom("invalid SAPI validation severity")),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Finding {
    rule_id: String,
    message: String,
    location: Option<String>,
    #[serde(deserialize_with = "validation_severity")]
    severity: Severity,
    #[serde(flatten)]
    context: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
struct Validation {
    valid: bool,
    errors: Option<Vec<JsonObject<Finding>>>,
    warnings: Option<Vec<JsonObject<Finding>>>,
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}

impl Validation {
    fn parse(body: &str) -> Option<ValidationResult> {
        let JsonObject(report) = serde_json::from_str::<JsonObject<Self>>(body).ok()?;
        if !validation_metadata(&report.extra) {
            return None;
        }
        let mut findings = Findings::new("SAPI");
        for (is_error, list) in [(true, report.errors), (false, report.warnings)] {
            for JsonObject(finding) in list.unwrap_or_default() {
                if !finding
                    .context
                    .iter()
                    .all(|(name, value)| safe_context(name, value))
                {
                    return None;
                }
                // MRP also returns SK CIUS errors in the warnings array.
                let severity = if is_error {
                    Severity::Error
                } else {
                    finding.severity
                };
                findings.add(
                    severity,
                    &finding.rule_id,
                    finding.location.as_deref(),
                    &finding.message,
                )?;
            }
        }
        Some(findings.finish(report.valid))
    }
}
/// One page of the receive listing.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Listing {
    documents: Vec<Listed>,
    #[serde(default)]
    next_page_token: Option<String>,
}

/// The listing names a document by documentId; a provider may name its own
/// id apart.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Listed {
    #[serde(default)]
    provider_document_id: Option<String>,
    #[serde(default)]
    document_id: Option<String>,
}

/// One channel's access point.
#[derive(Clone, Copy)]
pub(crate) struct Sapi<'a> {
    base: &'a str,
    client_id: &'a str,
    client_secret: &'a str,
    headers: &'a BTreeMap<String, String>,
}

impl<'a> Sapi<'a> {
    /// The caller has checked that the endpoint and every credential are set.
    pub(crate) fn new(
        endpoint: &'a str,
        credentials: &'a BTreeMap<String, String>,
        headers: &'a BTreeMap<String, String>,
    ) -> Self {
        let credential = |name: &str| {
            credentials
                .get(name)
                .map(String::as_str)
                .unwrap_or_default()
        };
        Self {
            base: endpoint.trim_end_matches('/'),
            client_id: credential("client_id"),
            client_secret: credential("client_secret"),
            headers,
        }
    }

    fn key(&self) -> TokenKey {
        // Tenant-specific extra request headers are also part of a route.
        let mut digest = Sha256::new();
        for field in [self.base, self.client_id, self.client_secret]
            .into_iter()
            .chain(
                self.headers
                    .iter()
                    .flat_map(|(name, value)| [name.as_str(), value.as_str()]),
            )
        {
            digest.update(field.len().to_le_bytes());
            digest.update(field.as_bytes());
        }
        digest.finalize().into()
    }

    fn url(&self, segments: &[&str]) -> Result<Url, Failure> {
        let mut url = Url::parse(self.base).map_err(|_| Failure::local("Invalid SAPI endpoint"))?;
        if self.client_id.is_empty()
            || self.client_secret.is_empty()
            || !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || segments
                .iter()
                .any(|segment| matches!(*segment, "" | "." | ".."))
        {
            return Err(Failure::local(
                "Invalid SAPI configuration or document identifier",
            ));
        }
        url.path_segments_mut()
            .map_err(|_| Failure::local("the endpoint cannot have a path"))?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }

    fn request(&self, method: Method, url: Url) -> Result<RequestBuilder, Failure> {
        let mut request = client().request(method, url);
        for (name, value) in self.headers {
            // Extra headers cannot add a second route, credential or key.
            if [
                "host",
                "authorization",
                "content-length",
                "transfer-encoding",
                "content-type",
                "idempotency-key",
                "x-peppol-participant-id",
            ]
            .iter()
            .any(|reserved| name.eq_ignore_ascii_case(reserved))
            {
                return Err(Failure::local("A SAPI transport header is reserved"));
            }
            let mut value =
                HeaderValue::from_str(value).map_err(|_| Failure::local("Invalid SAPI header"))?;
            value.set_sensitive(true);
            request = request.header(name, value);
        }
        Ok(request)
    }

    /// Signs in for a new token and keeps it. Returns the token and its
    /// lifetime in seconds.
    async fn sign_in(&self) -> Result<(String, u64), Failure> {
        #[derive(Deserialize)]
        struct Answer {
            access_token: String,
            expires_in: u64,
        }
        let credentials = json!({
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
        });
        let response = json_body(
            self.request(Method::POST, self.url(&["auth", "token"])?)?,
            &credentials,
        )
        .send()
        .await
        .map_err(Failure::unreachable)?;
        let status = response.status();
        let body = bounded_body(response, MAX_CONTROL_RESPONSE).await?;
        if !status.is_success() {
            return Err(Failure::answered(status, &body));
        }
        let JsonObject(answer) = serde_json::from_str::<JsonObject<Answer>>(&body)
            .map_err(|_| Failure::invalid_response())?;
        if answer.access_token.is_empty()
            || !answer.access_token.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(Failure::invalid_response());
        }
        let lifetime = Duration::from_secs(answer.expires_in).saturating_sub(TOKEN_MARGIN);
        let mut cache = tokens();
        cache.retain(|_, token| token.expires > Instant::now());
        cache.insert(
            self.key(),
            Token {
                value: answer.access_token.clone(),
                expires: Instant::now()
                    .checked_add(lifetime)
                    .ok_or_else(Failure::invalid_response)?,
            },
        );
        Ok((answer.access_token, answer.expires_in))
    }

    async fn token(&self) -> Result<String, Failure> {
        let cached = tokens()
            .get(&self.key())
            .filter(|token| token.expires > Instant::now())
            .map(|token| token.value.clone());
        match cached {
            Some(token) => Ok(token),
            None => Ok(self.sign_in().await?.0),
        }
    }

    fn forget(&self) {
        tokens().remove(&self.key());
    }

    /// Calls with the kept token; a refused token is renewed once.
    async fn call(
        &self,
        method: Method,
        url: Url,
        policy: CallPolicy,
        build: impl Fn(RequestBuilder) -> RequestBuilder,
    ) -> Result<(StatusCode, String), Failure> {
        let mut renewed = false;
        loop {
            let token = policy.authorize(self.token()).await?;
            let request = build(
                self.request(method.clone(), url.clone())?
                    .bearer_auth(&token),
            );
            policy.check_deadline()?;
            let response = request.send().await.map_err(Failure::unreachable)?;
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && !renewed {
                self.forget();
                renewed = true;
                continue;
            }
            let body = match policy {
                CallPolicy::Bounded { limit } => {
                    bounded_body(
                        response,
                        if status.is_success() {
                            limit
                        } else {
                            MAX_CONTROL_RESPONSE
                        },
                    )
                    .await?
                }
                CallPolicy::Submission { .. } => {
                    bounded_body(response, MAX_CONTROL_RESPONSE).await?
                }
            };
            return Ok((status, body));
        }
    }

    /// Calls on behalf of `participant` and expects success.
    async fn call_as(
        &self,
        method: Method,
        url: Url,
        participant: &str,
        limit: usize,
    ) -> Result<String, Failure> {
        let (status, body) = self
            .call(method, url, CallPolicy::Bounded { limit }, |request| {
                request.header("X-Peppol-Participant-Id", participant)
            })
            .await?;
        if !status.is_success() {
            return Err(Failure::answered(status, &body));
        }
        Ok(body)
    }

    pub(super) async fn validate(
        &self,
        participant: &str,
        xml: &str,
    ) -> Result<ValidationResult, Failure> {
        let url = self.url(&["document", "validate"])?;
        let policy = CallPolicy::Bounded {
            limit: MAX_CONTROL_RESPONSE,
        };
        let (status, body) = self
            .call(Method::POST, url, policy, |request| {
                request
                    .header("X-Peppol-Participant-Id", participant)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(xml.to_owned())
            })
            .await?;
        if status != StatusCode::OK {
            return Err(Failure::answered(status, &body));
        }
        Validation::parse(&body).ok_or_else(Failure::invalid_report)
    }

    /// Hands a document to the access point. A 202 confirms technical
    /// receipt only, not delivery to the receiver.
    pub(crate) async fn send(
        &self,
        metadata: &Metadata,
        submission: &str,
        idempotency_key: Uuid,
        deadline: tokio::time::Instant,
    ) -> Outcome {
        let answer = match self.url(&["document", "send"]) {
            Ok(url) => {
                self.call(
                    Method::POST,
                    url,
                    CallPolicy::Submission { deadline },
                    |request| {
                        let request = request
                            .header("Idempotency-Key", idempotency_key.to_string())
                            .header("X-Peppol-Participant-Id", &metadata.sender_participant_id);
                        request
                            .header(CONTENT_TYPE, "application/json")
                            .body(submission.to_owned())
                    },
                )
                .await
            }
            Err(failure) => Err(failure),
        };
        let (status, body) = match answer {
            Ok(answer) => answer,
            Err(failure) => return failure.outcome(),
        };
        if !status.is_success() {
            let failure = Failure::answered(status, &body);
            // SAPI-PROC-005 leaves a possible dispatch unresolved.
            if status == StatusCode::UNPROCESSABLE_ENTITY
                && serde_json::from_str::<Value>(&body)
                    .is_ok_and(|value| value["error"]["code"] == "SAPI-PROC-005")
            {
                return Outcome::new(
                    DeliveryStatus::Unconfirmed,
                    failure.http_status,
                    failure.message,
                );
            }
            return failure.outcome();
        }
        let (result, id) = SendAnswer::outcome(&body, &metadata.document_id);
        let decision = match result {
            DeliveryStatus::Accepted => "ACCEPTED",
            DeliveryStatus::Rejected => "REJECTED",
            _ => "UNCONFIRMED",
        };
        let mut outcome = Outcome::new(
            result,
            i32::from(status.as_u16()),
            format!("HTTP {}: {decision}", status.as_u16()),
        );
        outcome.provider_document_id = id;
        outcome
    }

    pub(super) async fn inbox(
        &self,
        participant: &str,
        cursor: Option<&str>,
    ) -> Result<Page<InboxItem>, Failure> {
        let mut url = self.url(&["document", "receive"])?;
        url.query_pairs_mut()
            .append_pair("status", "RECEIVED")
            .append_pair("limit", PAGE_SIZE);
        if let Some(token) = cursor {
            url.query_pairs_mut().append_pair("pageToken", token);
        }
        let body = self
            .call_as(Method::GET, url, participant, MAX_CONTROL_RESPONSE)
            .await?;
        let JsonObject(page) = serde_json::from_str::<JsonObject<Listing>>(&body)
            .map_err(|_| Failure::invalid_response())?;
        let mut items = Vec::new();
        for document in page.documents {
            let id = document
                .provider_document_id
                .or(document.document_id)
                .filter(|id| !id.is_empty() && !id.contains('\0'))
                .ok_or_else(Failure::invalid_envelope)?;
            items.push(InboxItem {
                download_state: Default::default(),
                warnings: None,
                id,
                approval: None,
                updated_at: None,
            });
        }
        let next_cursor = page.next_page_token.filter(|token| !token.is_empty());
        if next_cursor.is_some() && next_cursor.as_deref() == cursor {
            return Err(Failure::invalid_response());
        }
        Ok(Page {
            items,
            has_more: next_cursor.is_some(),
            next_cursor,
        })
    }

    /// A waiting document: its metadata as the access point gives it, and
    /// the XML as it came over the network.
    pub(crate) async fn fetch(
        &self,
        participant: &str,
        id: &str,
    ) -> Result<(Value, String), Failure> {
        let body = self
            .call_as(
                Method::GET,
                self.url(&["document", "receive", id])?,
                participant,
                MAX_ENVELOPE,
            )
            .await?;
        received_payload(&body)
    }

    /// Tells the access point the document is kept, so it is not listed again.
    pub(crate) async fn acknowledge(&self, participant: &str, id: &str) -> Result<(), Failure> {
        let url = self.url(&["document", "receive", id, "acknowledge"])?;
        self.call_as(Method::POST, url, participant, MAX_CONTROL_RESPONSE)
            .await
            .map(|_| ())
    }

    /// Signs in afresh and, given the participant, reads its inbox.
    pub(crate) async fn test(&self, participant: &str) -> Result<Test, Failure> {
        self.forget();
        let (_, token_seconds) = self.sign_in().await?;
        let mut test = Test {
            token_seconds,
            inbox_readable: false,
            company_id: String::new(),
            company_name: String::new(),
            participant_id: participant.into(),
            sandbox: None,
        };
        if !participant.is_empty() {
            let mut url = self.url(&["document", "receive"])?;
            url.query_pairs_mut()
                .append_pair("status", "RECEIVED")
                .append_pair("limit", "1");
            let body = self
                .call_as(Method::GET, url, participant, MAX_CONTROL_RESPONSE)
                .await?;
            serde_json::from_str::<JsonObject<Listing>>(&body)
                .map_err(|_| Failure::invalid_response())?;
            test.inbox_readable = true;
        }
        Ok(test)
    }
}

#[cfg(test)]
mod tests {
    use super::sha256_hex;
    use super::{DeliveryStatus, SendAnswer, Severity, Validation, bounded_body, received_payload};
    use crate::http::inbox_body;
    use serde_json::json;

    #[test]
    fn transport_rejects_reserved_headers_and_omits_raw_error_responses() {
        let credentials = std::collections::BTreeMap::from([
            ("client_id".to_owned(), "erp".to_owned()),
            ("client_secret".to_owned(), "private".to_owned()),
        ]);
        for name in [
            "Idempotency-Key",
            "Host",
            "X-Peppol-Participant-ID",
            "authorization",
        ] {
            let headers =
                std::collections::BTreeMap::from([(name.to_owned(), "override".to_owned())]);
            let provider = super::Sapi::new("https://example.invalid/sapi", &credentials, &headers);
            assert!(
                provider
                    .request(
                        reqwest::Method::POST,
                        provider.url(&["document", "send"]).unwrap()
                    )
                    .is_err()
            );
        }
        let failure = crate::Failure::answered(
            reqwest::StatusCode::UNAUTHORIZED,
            r#"{"error":{"code":"SAPI-AUTH-001","message":"secret","retryable":false}}"#,
        );
        assert!(failure.message.contains("SAPI-AUTH-001"));
        assert!(!failure.message.contains("secret"));
    }

    #[tokio::test(start_paused = true)]
    async fn submission_deadline_before_and_during_oauth_is_retryable() {
        use tokio::time::{Duration, Instant};

        let policy = super::CallPolicy::Submission {
            deadline: Instant::now() + Duration::from_secs(1),
        };
        let late = policy.authorize(async {
            tokio::time::advance(Duration::from_secs(1)).await;
            Ok("late token".to_owned())
        }).await.unwrap_err();
        assert_eq!(late.kind, crate::FailureKind::Unavailable);
        assert!(late.retryable);
        assert_eq!(late.outcome().status, DeliveryStatus::Failed);

        let expired = policy.authorize(async {
            panic!("expired submission attempted OAuth renewal")
        }).await.unwrap_err();
        assert!(expired.retryable);
        assert_eq!(expired.outcome().status, DeliveryStatus::Failed);
    }

    #[test]
    fn nullable_sapi_ids_still_need_independent_acceptance_evidence() {
        let id = "7f6527e8-47d7-41db-89ba-96819284aac2";
        for answer in [
            json!({"status":"ACCEPTED","providerDocumentId":id,"documentId":null}),
            json!({"status":"ACCEPTED","providerDocumentId":null,"documentId":id}),
        ] {
            assert_eq!(SendAnswer::outcome(&answer.to_string(), "FA-1"), (DeliveryStatus::Accepted, id.into()));
        }
        for answer in [
            json!({"status":"ACCEPTED","providerDocumentId":null,"documentId":null}),
            json!({"status":"ACCEPTED","providerDocumentId":null,"documentId":"FA-1"}),
            json!({"status":"ACCEPTED","providerDocumentId":0,"documentId":id}),
            json!({"status":null,"providerDocumentId":id}),
        ] {
            assert_eq!(SendAnswer::outcome(&answer.to_string(), "FA-1").0, DeliveryStatus::Unconfirmed);
        }
        let rejected = r#"{"status":"REJECTED","providerDocumentId":null,"documentId":null}"#;
        assert_eq!(SendAnswer::outcome(rejected, "FA-1").0, DeliveryStatus::Rejected);
    }

    #[test]
    fn provider_acceptance_needs_a_provider_identifier() {
        let id = "7f6527e8-47d7-41db-89ba-96819284aac2";
        let mut answer = serde_json::json!({"status":"ACCEPTED","documentId":id});
        assert_eq!(
            SendAnswer::outcome(&answer.to_string(), "FA-1"),
            (DeliveryStatus::Accepted, id.into())
        );
        assert_eq!(
            SendAnswer::outcome(&answer.to_string(), id).0,
            DeliveryStatus::Unconfirmed
        );
        answer["providerDocumentId"] = id.into();
        assert_eq!(
            SendAnswer::outcome(&answer.to_string(), "FA-1"),
            (DeliveryStatus::Accepted, id.into())
        );
        assert_eq!(
            SendAnswer::outcome(r#"{"status":"ACCEPTED","documentId":"FA-1"}"#, "FA-1").0,
            DeliveryStatus::Unconfirmed
        );
    }

    #[test]
    fn validation_needs_explicit_confirmation_and_no_errors_in_either_list() {
        for body in [
            "{}",
            "true",
            "[true,null,null]",
            r#"{"valid":"true"}"#,
            r#"{"valid":null}"#,
            r#"{"valid":false,"valid":true}"#,
            r#"{"valid":true,"errors":null,"errors":[]}"#,
            r#"{"valid":true,"warnings":[],"warnings":null}"#,
            r#"{"valid":true,"error":"service unavailable"}"#,
            r#"{"valid":true,"status":"REJECTED"}"#,
            r#"{"valid":true,"isValid":false}"#,
            r#"{"valid":true,"metadata":{"trace":"\u0000"}}"#,
            r#"{"valid":true,"metadata":{"valid":false}}"#,
            r#"{"valid":true,"warnings":[["SK-01","x",null,"WARNING"]]}"#,
            r#"{"valid":true,"warnings":[{"ruleId":"SK-01","message":"x","severity":"UNKNOWN"}]}"#,
            r#"{"valid":true,"warnings":[{"ruleId":"SK-01","message":"x","severity":{"WARNING":null}}]}"#,
            r#"{"valid":true,"warnings":[{"ruleId":"SK-01","message":"x","severity":"ERROR","severity":"WARNING"}]}"#,
            r#"{"valid":true,"warnings":[{"ruleId":"SK-01","message":"x","severity":"WARNING","error":true}]}"#,
        ] {
            assert!(Validation::parse(body).is_none(), "{body}");
        }
        for body in [
            r#"{"valid":false,"errors":null,"warnings":[]}"#,
            r#"{"valid":true,"errors":[{"ruleId":"BR-01","message":"Missing ID","severity":"WARNING"}]}"#,
            r#"{"valid":true,"warnings":[{"ruleId":"SK-04","message":"Missing VAT ID","severity":"ERROR"}]}"#,
        ] {
            let result = Validation::parse(body).unwrap();
            assert!(!result.accepted, "{body}");
            assert_eq!(result.issues[0].severity, Severity::Error, "{body}");
            assert_eq!(result.omitted, 0);
        }
        let result = Validation::parse(r#"{"valid":true,"errors":null,"warnings":null}"#).unwrap();
        assert!(result.accepted);
        assert!(result.issues.is_empty());
    }

    #[test]
    fn validation_accepts_tracing_metadata_and_bounds_only_the_displayed_text() {
        let report = json!({
            "valid": true, "requestId": "123", "timestamp": "2027-01-10T10:00:00Z",
            "traceId": "456", "metadata": {"provider": "stub"},
            "warnings": [{
                "severity": "WARNING", "ruleId": "Ž".repeat(129),
                "location": "Č".repeat(1025), "message": "ň".repeat(2049),
                "source": "SK", "field": "VAT", "context": {"line": 7}
            }]
        });
        let result = Validation::parse(&report.to_string()).unwrap();
        assert!(result.accepted);
        assert_eq!(result.omitted, 0);
        assert_eq!(
            result.issues[0].path,
            format!("SAPI {}… {}…", "Ž".repeat(127), "Č".repeat(1023))
        );
        assert_eq!(result.issues[0].message, format!("{}…", "ň".repeat(2047)));
        for field in ["ruleId", "location", "message", "source"] {
            let mut unsafe_report = report.clone();
            unsafe_report["warnings"][0][field] = format!("{}\0", "x".repeat(3000)).into();
            assert!(
                Validation::parse(&unsafe_report.to_string()).is_none(),
                "{field}"
            );
        }
    }

    #[test]
    fn validation_prioritizes_late_errors_and_checks_even_omitted_findings() {
        let warnings: Vec<_> = (0..105)
            .map(|i| {
                json!({
                    "severity": "WARNING", "ruleId": format!("W{i}"), "message": "Review"
                })
            })
            .collect();
        let mut report = json!({"valid": false, "warnings": warnings});
        let rejected = Validation::parse(&report.to_string()).unwrap();
        assert!(!rejected.accepted);
        assert_eq!(rejected.issues.len(), 101);
        assert_eq!(rejected.issues[0].severity, Severity::Error);
        assert_eq!(rejected.issues[100].path, "SAPI W99");
        assert_eq!(rejected.omitted, 5);

        report["valid"] = true.into();
        report["warnings"][102]["severity"] = "ERROR".into();
        report["warnings"][103]["severity"] = "ERROR".into();
        let result = Validation::parse(&report.to_string()).unwrap();
        assert!(!result.accepted);
        assert_eq!(result.issues.len(), 100);
        assert_eq!(result.issues[0].path, "SAPI W102");
        assert_eq!(result.issues[1].path, "SAPI W103");
        assert_eq!(result.issues[2].path, "SAPI W0");
        assert_eq!(result.issues[99].path, "SAPI W97");
        assert_eq!(result.omitted, 5);
        report["warnings"][104]["message"] = " ".into();
        assert!(Validation::parse(&report.to_string()).is_none());
    }

    #[test]
    fn inbox_preserves_utf8_and_rejects_malformed_bytes_before_parsing_json() {
        let valid = "{\"payload\":\"<Invoice>Žilina \u{fffd}</Invoice>\"}";
        assert_eq!(inbox_body(valid.as_bytes().to_vec()).unwrap(), valid);
        let malformed = b"{\"payload\":\"<Invoice>\xff</Invoice>\"}";
        assert!(inbox_body(malformed.to_vec()).is_err());
    }

    #[test]
    fn receive_requires_xml_and_checks_the_exact_payload_before_storage() {
        let payload = "<Invoice>Žilina</Invoice>\r\n";
        let mut envelope =
            serde_json::json!({"metadata": {}, "payload": payload, "payloadFormat": "XML"});
        assert_eq!(received_payload(&envelope.to_string()).unwrap().1, payload);
        envelope["checksum"] = sha256_hex(payload.as_bytes()).into();
        assert_eq!(received_payload(&envelope.to_string()).unwrap().1, payload);
        envelope["payload"] = payload.trim().into();
        assert!(received_payload(&envelope.to_string()).is_err());
        for invalid in [
            serde_json::json!({"metadata": {}, "payload": payload, "payloadFormat": "XML", "checksum": null}),
            serde_json::json!({"metadata": {}, "payload": payload}),
            serde_json::json!({"metadata": {}, "payload": payload, "payloadFormat": "PDF"}),
            serde_json::json!({"metadata": {}, "payload": "a\0b", "payloadFormat": "XML"}),
            serde_json::json!({"metadata": {"fields": ["\0"]}, "payload": payload, "payloadFormat": "XML"}),
        ] {
            assert!(received_payload(&invalid.to_string()).is_err());
        }
    }

    #[test]
    fn mrp_detail_requires_available_unencoded_xml() {
        let payload = "<Invoice>Žilina</Invoice>\r\n";
        let envelope = serde_json::json!({
            "metadata": {}, "payload": payload, "payloadFormat": "application/xml",
            "payloadEncoding": "xml", "contentStatus": "AVAILABLE",
            "checksum": sha256_hex(payload.as_bytes())
        });
        assert_eq!(received_payload(&envelope.to_string()).unwrap().1, payload);
        for (field, invalid) in [
            ("payloadEncoding", "base64"),
            ("contentStatus", "PURGED"),
            ("contentStatus", "UNAVAILABLE"),
            ("checksum", "wrong"),
        ] {
            let mut changed = envelope.clone();
            changed[field] = invalid.into();
            assert!(received_payload(&changed.to_string()).is_err());
        }
    }

    #[tokio::test]
    async fn receive_bounds_chunked_responses_without_content_length() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let replies = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0; 1024];
                let _ = socket.read(&mut buf).await.unwrap();
                socket.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n").await.unwrap();
            }
        });
        let fetch = || super::client().get(&url).send();
        assert_eq!(
            bounded_body(fetch().await.unwrap(), 6).await.unwrap(),
            "abcdef"
        );
        assert!(bounded_body(fetch().await.unwrap(), 5).await.is_err());
        replies.await.unwrap();
    }
}
