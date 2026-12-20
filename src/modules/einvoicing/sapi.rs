//! SAPI-SK 1.0, the Slovak standard interface between software and a Peppol
//! access point (https://www.sapi-sk.sk). Every provider implementing it is
//! reached the same way: OAuth 2.0 client credentials for a short-lived
//! token, then the UBL document in a JSON envelope with its routing.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, RequestBuilder, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::JsonObject;
use super::format::{Issue, Severity};
use super::storage::DeliveryStatus;
use super::transport::{Outcome, client_builder, truncate};
use crate::modules::xml::XmlElement;

const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
/// The largest page the receive listing gives.
const PAGE_SIZE: &str = "100";
/// Pages read per receive, so one receive stays bounded.
const MAX_PAGES: usize = 20;
// Bound the JSON envelope as it arrives, before allocating a decoded XML tree.
const MAX_ENVELOPE: usize = 109 * 1024 * 1024;
const MAX_CONTROL_RESPONSE: usize = 1024 * 1024;
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(30);
/// A token is renewed this long before it expires.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum CallPolicy {
    Submission { deadline: tokio::time::Instant },
    Bounded { limit: usize },
}

// Neither the OAuth secret nor the invoice may follow a provider redirect.
fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the SAPI client builds")
    })
}

/// The routing of a document, carried next to it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Metadata {
    pub document_id: String,
    pub document_type_id: String,
    pub process_id: String,
    pub sender_participant_id: String,
    pub receiver_participant_id: String,
    /// RFC 3339.
    pub creation_date_time: String,
}

fn child<'a>(element: &'a XmlElement, namespace: &str, local: &str) -> Option<&'a XmlElement> {
    element.children.iter().find(|child| {
        child.name.namespace.as_deref() == Some(namespace) && child.name.local == local
    })
}

fn text(element: Option<&XmlElement>, path: &str) -> Result<String, String> {
    element
        .map(|element| element.text.trim().to_string())
        .filter(|text| !text.is_empty())
        .ok_or_else(|| format!("the document has no {path}"))
}

/// `scheme:value` of a party's electronic address.
pub(super) fn participant(document: &XmlElement, party: &str) -> Result<String, String> {
    let path = format!("cac:{party}/cac:Party/cbc:EndpointID");
    let endpoint = child(document, CAC, party)
        .and_then(|party| child(party, CAC, "Party"))
        .and_then(|party| child(party, CBC, "EndpointID"));
    let value = text(endpoint, &path)?;
    let scheme = endpoint
        .and_then(|endpoint| {
            endpoint
                .attributes
                .iter()
                .find(|(name, _)| name.namespace.is_none() && name.local == "schemeID")
        })
        .map(|(_, scheme)| scheme.trim())
        .filter(|scheme| !scheme.is_empty())
        .ok_or_else(|| format!("the document has no {path}/@schemeID"))?;
    Ok(format!("{scheme}:{value}"))
}

impl Metadata {
    pub(super) fn submission(&self, xml: &str) -> String {
        json!({
            "metadata": self,
            "payload": xml,
            "payloadFormat": "XML",
            "checksum": crate::digest::sha256_hex(xml.as_bytes()),
        }).to_string()
    }

    pub(super) fn for_sender(
        document: &XmlElement,
        created: jiff::Timestamp,
        participant_id: &str,
    ) -> Result<Self, String> {
        let metadata = Self::of(document, created)?;
        if !participant_id.is_empty() && !metadata.sender_participant_id.eq_ignore_ascii_case(participant_id) {
            return Err(format!(
                "the document is sent by {}, but the channel sends for {}",
                metadata.sender_participant_id, participant_id
            ));
        }
        Ok(metadata)
    }

    /// Reads the routing out of a Peppol UBL invoice or credit note.
    pub(crate) fn of(document: &XmlElement, created: jiff::Timestamp) -> Result<Self, String> {
        let namespace = document
            .name
            .namespace
            .as_deref()
            .ok_or("the document's root element has no namespace")?;
        let customization = text(
            child(document, CBC, "CustomizationID"),
            "cbc:CustomizationID",
        )?;
        let version = child(document, CBC, "UBLVersionID")
            .map(|version| version.text.trim())
            .filter(|version| !version.is_empty())
            .unwrap_or("2.1");
        Ok(Self {
            document_id: text(child(document, CBC, "ID"), "cbc:ID")?,
            document_type_id: format!(
                "{namespace}::{}##{customization}::{version}",
                document.name.local
            ),
            process_id: text(child(document, CBC, "ProfileID"), "cbc:ProfileID")?,
            sender_participant_id: participant(document, "AccountingSupplierParty")?,
            receiver_participant_id: participant(document, "AccountingCustomerParty")?,
            creation_date_time: created.to_string(),
        })
    }
}

/// Why a call to the access point did not succeed.
#[derive(Debug)]
pub(crate) struct Failure {
    /// 0 when no answer came.
    pub http_status: i32,
    pub message: String,
    /// Trying again later may succeed.
    pub retryable: bool,
}

impl Failure {
    fn local(message: impl Into<String>) -> Self {
        Self {
            http_status: 0,
            message: message.into(),
            retryable: false,
        }
    }

    fn unreachable(error: reqwest::Error) -> Self {
        Self {
            http_status: 0,
            message: truncate(error.to_string()),
            retryable: true,
        }
    }

    /// Reads a SAPI-SK error, or the OAuth 2.0 error of a token endpoint,
    /// out of an answer.
    fn answered(status: StatusCode, body: &str) -> Self {
        let value = serde_json::from_str::<Value>(body).unwrap_or_default();
        let field = |value: &Value, name: &str| {
            value
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let error = &value["error"];
        let (message, retryable) = if error.is_object() {
            (
                format!("{} {}", field(error, "code"), field(error, "message")),
                error["retryable"].as_bool(),
            )
        } else if error.is_string() {
            (
                format!(
                    "{} {}",
                    field(&value, "error"),
                    field(&value, "error_description")
                ),
                None,
            )
        } else {
            (truncate(body.to_string()), None)
        };
        let message = message.trim();
        Self {
            http_status: i32::from(status.as_u16()),
            message: if message.is_empty() {
                format!("HTTP {status}")
            } else {
                format!("HTTP {}: {message}", status.as_u16())
            },
            retryable: retryable
                .unwrap_or(status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()),
        }
    }

    /// A send that did not go through; `response` is what the delivery keeps.
    fn outcome(self, response: String) -> Outcome {
        Outcome {
            status: if self.retryable {
                DeliveryStatus::Failed
            } else {
                DeliveryStatus::Rejected
            },
            http_status: self.http_status,
            response,
            provider_document_id: String::new(),
        }
    }
}

struct Token {
    value: String,
    expires: Instant,
}

type TokenKey = (String, String, String);

fn json_body(request: RequestBuilder, body: &Value) -> RequestBuilder {
    request
        .header(CONTENT_TYPE, "application/json")
        .body(body.to_string())
}

// Lossy decoding would change the original XML before its digest is recorded.
fn inbox_body(bytes: Vec<u8>) -> Result<String, Failure> {
    String::from_utf8(bytes).map_err(|_| Failure::local("the inbox answer is not UTF-8"))
}

async fn bounded_body(mut response: reqwest::Response, limit: usize) -> Result<String, Failure> {
    let too_large = || Failure::local(crate::i18n::text("server-receipt-too-large"));
    if response.content_length().is_some_and(|size| size > limit as u64) {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(Failure::unreachable)? {
        if chunk.len() > limit - bytes.len() {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    inbox_body(bytes)
}

fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Object(object) => object.iter().any(|(key, value)| key.contains('\0') || contains_nul(value)),
        Value::Array(values) => values.iter().any(contains_nul),
        _ => false,
    }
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
    fn present_checksum<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<String>, D::Error> {
        String::deserialize(input).map(Some)
    }

    let invalid = || Failure::local(crate::i18n::text("server-receipt-envelope"));
    let Envelope {
        metadata, payload, checksum, payload_format: PayloadFormat::Xml,
        payload_encoding: PayloadEncoding::Xml, content_status: ContentStatus::Available,
    } = serde_json::from_str(body).map_err(|_| invalid())?;
    if payload.len() > crate::modules::xml::MAX_DOCUMENT_BYTES {
        return Err(Failure::local(crate::i18n::text("server-receipt-too-large")));
    }
    if payload.is_empty() || payload.contains('\0') || !metadata.is_object() || contains_nul(&metadata) {
        return Err(invalid());
    }
    if let Some(expected) = checksum
        && expected != crate::digest::sha256_hex(payload.as_bytes())
    {
        return Err(Failure::local(crate::i18n::text("server-receipt-checksum")));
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

/// The access point's answer to a send.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendAnswer {
    #[serde(default)]
    status: String,
    #[serde(default)]
    provider_document_id: String,
    #[serde(default)]
    document_id: String,
}

impl SendAnswer {
    fn outcome(body: &str, invoice_number: &str) -> (DeliveryStatus, String) {
        let Ok(JsonObject(answer)) = serde_json::from_str::<JsonObject<Self>>(body) else {
            return (DeliveryStatus::Unconfirmed, String::new());
        };
        // MRP supplies its own UUID as documentId. Other providers may
        // simply echo the supplier's invoice number in that field.
        let mut id = answer.provider_document_id;
        if id.is_empty() && let Ok(document) = Uuid::parse_str(&answer.document_id)
            && !document.is_nil() && Uuid::parse_str(invoice_number).ok() != Some(document)
        {
            id = answer.document_id;
        }
        if id.trim().is_empty() || id.contains('\0') {
            id.clear();
        }
        let status = match answer.status.as_str() {
            "ACCEPTED" if !id.is_empty() => DeliveryStatus::Accepted,
            "REJECTED" => DeliveryStatus::Rejected,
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

// Ignore provider context only when it carries no alternative decision.
fn safe_context(name: &str, value: &Value) -> bool {
    let decisions = ["valid", "isValid", "status", "error", "isError", "errors", "warnings", "severity"];
    if name.contains('\0') || decisions.iter().any(|field| field.eq_ignore_ascii_case(name)) {
        return false;
    }
    match value {
        Value::String(text) => !text.contains('\0'),
        Value::Object(object) => object.iter().all(|(key, value)| safe_context(key, value)),
        Value::Array(values) => values.iter().all(|value| safe_context("", value)),
        _ => true,
    }
}

fn validation_metadata(extra: &BTreeMap<String, Value>) -> bool {
    extra.iter().all(|(name, value)| {
        let allowed = match name.as_str() {
            "requestId" | "traceId" | "correlationId" | "timestamp" => value.is_string() || value.is_number(),
            "metadata" => value.is_object(),
            _ => return false,
        };
        (allowed || value.is_null()) && safe_context(name, value)
    })
}

fn display_text(text: &str, limit: usize) -> String {
    let mut shown: String = text.chars().take(limit).collect();
    if shown.len() < text.len() {
        shown.pop();
        shown.push('…');
    }
    shown
}

pub(super) struct ValidationResult {
    pub(super) accepted: bool,
    pub(super) issues: Vec<Issue>,
    pub(super) omitted: u32,
}

impl Validation {
    fn parse(body: &str) -> Option<ValidationResult> {
        const LIMIT: usize = 100;
        let JsonObject(report) = serde_json::from_str::<JsonObject<Self>>(body).ok()?;
        if !validation_metadata(&report.extra) {
            return None;
        }
        let mut errors = Vec::new();
        let mut warnings = Vec::new();
        let mut has_error = false;
        let mut total = 0usize;
        for (is_error, findings) in [(true, report.errors), (false, report.warnings)] {
            for JsonObject(finding) in findings.unwrap_or_default() {
                let rule = finding.rule_id.trim();
                let location = finding.location.as_deref().unwrap_or_default().trim();
                if rule.is_empty() || finding.message.trim().is_empty()
                    || rule.contains('\0') || location.contains('\0') || finding.message.contains('\0')
                    || !finding.context.iter().all(|(name, value)| safe_context(name, value))
                {
                    return None;
                }
                // MRP also returns SK CIUS errors in the warnings array.
                let (severity, shown) = match finding.severity {
                    Severity::Warning if !is_error => (Severity::Warning, &mut warnings),
                    _ => {
                        has_error = true;
                        (Severity::Error, &mut errors)
                    }
                };
                total += 1;
                if shown.len() == LIMIT {
                    continue;
                }
                let rule = display_text(rule, 128);
                let location = display_text(location, 1024);
                shown.push(Issue {
                    severity,
                    path: format!("SAPI {rule} {location}").trim_end().to_string(),
                    message: display_text(&finding.message, 2048),
                });
            }
        }
        let mut issues = errors;
        issues.extend(warnings.into_iter().take(LIMIT - issues.len()));
        let omitted = u32::try_from(total - issues.len()).ok()?;
        if !report.valid && !has_error {
            issues.insert(0, Issue {
                severity: Severity::Error,
                path: "SAPI".into(),
                message: crate::i18n::text("server-invoice-provider-rejected"),
            });
        }
        Some(ValidationResult { accepted: report.valid && !has_error, issues, omitted })
    }
}

/// One page of the receive listing.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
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

/// What a sign-in checked.
pub(crate) struct Test {
    pub token_seconds: u64,
    pub inbox_readable: bool,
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
        (
            self.base.into(),
            self.client_id.into(),
            self.client_secret.into(),
        )
    }

    fn url(&self, segments: &[&str]) -> Result<Url, Failure> {
        let mut url = Url::parse(self.base).map_err(|error| Failure::local(error.to_string()))?;
        url.path_segments_mut()
            .map_err(|_| Failure::local("the endpoint cannot have a path"))?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }

    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        let mut request = client().request(method, url);
        for (name, value) in self.headers {
            request = request.header(name, value);
        }
        request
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
            self.request(Method::POST, self.url(&["auth", "token"])?),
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
        let answer: Answer = serde_json::from_str(&body).map_err(|error| {
            Failure::local(format!("the sign-in answer is not SAPI-SK: {error}"))
        })?;
        let lifetime = Duration::from_secs(answer.expires_in).saturating_sub(TOKEN_MARGIN);
        tokens().insert(
            self.key(),
            Token {
                value: answer.access_token.clone(),
                expires: Instant::now() + lifetime,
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
            let token = self.token().await?;
            if let CallPolicy::Submission { deadline } = policy
                && tokio::time::Instant::now() >= deadline
            {
                return Err(Failure::local("Submission time limit reached"));
            }
            let response = build(
                self.request(method.clone(), url.clone())
                    .bearer_auth(&token),
            )
            .send()
            .await
            .map_err(Failure::unreachable)?;
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && !renewed {
                self.forget();
                renewed = true;
                continue;
            }
            let body = match policy {
                CallPolicy::Bounded { limit } => {
                    bounded_body(response, if status.is_success() { limit } else { MAX_CONTROL_RESPONSE }).await?
                }
                CallPolicy::Submission { .. } => response.text().await.map_err(Failure::unreachable)?,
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

    async fn json_as(&self, method: Method, url: Url, participant: &str) -> Result<Value, Failure> {
        let body = self.call_as(method, url, participant, MAX_CONTROL_RESPONSE).await?;
        serde_json::from_str(&body)
            .map_err(|error| Failure::local(format!("the answer is not JSON: {error}")))
    }

    /// Validate the identical payload without submitting it or consuming a
    /// delivery key. Only an explicit answer from this provider can authorize
    /// submission. Keep non-protocol responses and OAuth errors private.
    pub(super) async fn validate(&self, participant: &str, xml: &str) -> Result<ValidationResult, tonic::Status> {
        let call = async {
            let url = self.url(&["document", "validate"])?;
            let policy = CallPolicy::Bounded { limit: MAX_CONTROL_RESPONSE };
            self.call(Method::POST, url, policy, |request| {
                request.header("X-Peppol-Participant-Id", participant)
                    .header(CONTENT_TYPE, "application/xml")
                    .body(xml.to_owned())
            }).await
        };
        let unavailable = || crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-provider-unavailable");
        let Ok(Ok((StatusCode::OK, body))) = tokio::time::timeout(VALIDATION_TIMEOUT, call).await else {
            return Err(unavailable());
        };
        Validation::parse(&body).ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-invoice-provider-invalid-report")
        })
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
                self.call(Method::POST, url, CallPolicy::Submission { deadline }, |request| {
                    let request = request
                        .header("Idempotency-Key", idempotency_key.to_string())
                        .header("X-Peppol-Participant-Id", &metadata.sender_participant_id);
                    request.header(CONTENT_TYPE, "application/json").body(submission.to_owned())
                })
                .await
            }
            Err(failure) => Err(failure),
        };
        let (status, body) = match answer {
            Ok(answer) => answer,
            Err(failure) => {
                let message = failure.message.clone();
                return failure.outcome(message);
            }
        };
        if !status.is_success() {
            // SAPI-PROC-005 means the provider cannot verify whether the
            // document went out. A fresh delivery could duplicate it.
            if status == StatusCode::UNPROCESSABLE_ENTITY
                && serde_json::from_str::<Value>(&body).is_ok_and(|value| value["error"]["code"] == "SAPI-PROC-005")
            {
                return Outcome {
                    status: DeliveryStatus::Unconfirmed,
                    http_status: i32::from(status.as_u16()),
                    provider_document_id: String::new(),
                    response: truncate(body),
                };
            }
            return Failure::answered(status, &body).outcome(truncate(body));
        }
        // Success without an answer that says the document was taken: it may
        // have been, so it is neither accepted nor safe to resend.
        let (status_of, provider_document_id) = SendAnswer::outcome(&body, &metadata.document_id);
        Outcome {
            status: status_of,
            http_status: i32::from(status.as_u16()),
            provider_document_id,
            response: truncate(body),
        }
    }

    /// The ids of the documents waiting for `participant`, oldest first.
    pub(crate) async fn waiting(&self, participant: &str) -> Result<Vec<String>, Failure> {
        let mut ids = Vec::new();
        let mut page_token: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut url = self.url(&["document", "receive"])?;
            url.query_pairs_mut()
                .append_pair("status", "RECEIVED")
                .append_pair("limit", PAGE_SIZE);
            if let Some(token) = &page_token {
                url.query_pairs_mut().append_pair("pageToken", token);
            }
            let body = self.call_as(Method::GET, url, participant, MAX_CONTROL_RESPONSE).await?;
            let page: Page = serde_json::from_str(&body).map_err(|error| {
                Failure::local(format!("the inbox answer is not SAPI-SK: {error}"))
            })?;
            for document in page.documents {
                if let Some(id) = document.provider_document_id.or(document.document_id)
                    && !id.is_empty()
                {
                    if id.contains('\0') {
                        return Err(Failure::local(crate::i18n::text("server-receipt-envelope")));
                    }
                    ids.push(id);
                }
            }
            page_token = page.next_page_token.filter(|token| !token.is_empty());
            if page_token.is_none() {
                break;
            }
        }
        Ok(ids)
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
        if participant.is_empty() {
            return Ok(Test {
                token_seconds,
                inbox_readable: false,
            });
        }
        let mut url = self.url(&["document", "receive"])?;
        url.query_pairs_mut()
            .append_pair("status", "RECEIVED")
            .append_pair("limit", "1");
        self.json_as(Method::GET, url, participant).await?;
        Ok(Test {
            token_seconds,
            inbox_readable: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{DeliveryStatus, SendAnswer, Severity, Validation, bounded_body, inbox_body, received_payload};
    use serde_json::json;

    #[test]
    fn provider_acceptance_needs_a_provider_identifier() {
        let id = "7f6527e8-47d7-41db-89ba-96819284aac2";
        let mut answer = serde_json::json!({"status":"ACCEPTED","documentId":id});
        assert_eq!(SendAnswer::outcome(&answer.to_string(), "FA-1"), (DeliveryStatus::Accepted, id.into()));
        assert_eq!(SendAnswer::outcome(&answer.to_string(), id).0, DeliveryStatus::Unconfirmed);
        answer["providerDocumentId"] = id.into();
        assert_eq!(SendAnswer::outcome(&answer.to_string(), "FA-1"), (DeliveryStatus::Accepted, id.into()));
        assert_eq!(
            SendAnswer::outcome(r#"{"status":"ACCEPTED","documentId":"FA-1"}"#, "FA-1").0,
            DeliveryStatus::Unconfirmed
        );
    }

    #[test]
    fn validation_needs_explicit_confirmation_and_no_errors_in_either_list() {
        for body in [
            "{}", "true", "[true,null,null]", r#"{"valid":"true"}"#,
            r#"{"valid":null}"#, r#"{"valid":false,"valid":true}"#,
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
        assert_eq!(result.issues[0].path, format!("SAPI {}… {}…", "Ž".repeat(127), "Č".repeat(1023)));
        assert_eq!(result.issues[0].message, format!("{}…", "ň".repeat(2047)));
        for field in ["ruleId", "location", "message", "source"] {
            let mut unsafe_report = report.clone();
            unsafe_report["warnings"][0][field] = format!("{}\0", "x".repeat(3000)).into();
            assert!(Validation::parse(&unsafe_report.to_string()).is_none(), "{field}");
        }
    }

    #[test]
    fn validation_prioritizes_late_errors_and_checks_even_omitted_findings() {
        let warnings: Vec<_> = (0..105).map(|i| json!({
            "severity": "WARNING", "ruleId": format!("W{i}"), "message": "Review"
        })).collect();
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
        let mut envelope = serde_json::json!({"metadata": {}, "payload": payload, "payloadFormat": "XML"});
        assert_eq!(received_payload(&envelope.to_string()).unwrap().1, payload);
        envelope["checksum"] = crate::digest::sha256_hex(payload.as_bytes()).into();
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
            "checksum": crate::digest::sha256_hex(payload.as_bytes())
        });
        assert_eq!(received_payload(&envelope.to_string()).unwrap().1, payload);
        for (field, invalid) in [
            ("payloadEncoding", "base64"), ("contentStatus", "PURGED"),
            ("contentStatus", "UNAVAILABLE"), ("checksum", "wrong"),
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
        assert_eq!(bounded_body(fetch().await.unwrap(), 6).await.unwrap(), "abcdef");
        assert!(bounded_body(fetch().await.unwrap(), 5).await.is_err());
        replies.await.unwrap();
    }
}
