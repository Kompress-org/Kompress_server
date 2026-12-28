//! iPoštár single-company REST API (https://ipostar.app/vyvojari).
//! The Agent API has different authentication, dispatch and acknowledgement
//! semantics and is never selected by inspecting or retrying a request.

pub mod answers;
mod report;
mod sync;
pub(crate) mod services;
#[cfg(test)]
mod tests;

use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use reqwest::{Method, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;
use uuid::Uuid;

use crate::http::{JsonObject, MAX_CONTROL_RESPONSE, bounded_body, client};
use crate::{DeliveryStatus, Failure, FailureKind, Metadata, Outcome, SubmissionIssue, Test, ValidationResult};

pub const IPOSTAR_ENDPOINT: &str = "https://ipostar.app/api/v1";
pub(super) const LIMITS: crate::DocumentLimits = crate::DocumentLimits { bytes: 5_000_000, lines: 5_000 };
const XML_LIMIT: usize = 10 * 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
pub(super) struct Ipostar<'a> {
    api_key: &'a str,
    #[cfg(test)]
    endpoint: &'a str,
}

#[cfg(feature = "test-transport")]
tokio::task_local! {
    pub static IPOSTAR_TRANSPORT: fn(&str, Option<&str>) -> (StatusCode, String);
}

struct Response {
    status: StatusCode,
    body: String,
    replayed: bool,
    retry_after: Option<u64>,
}

fn object<T: serde::de::DeserializeOwned>(body: &str) -> Result<T, Failure> {
    serde_json::from_str::<JsonObject<T>>(body)
        .map(|object| object.0)
        .map_err(|_| Failure::invalid_response())
}

#[derive(Clone, Copy)]
enum Request<'a> {
    Get,
    Xml,
    Answer(&'a str),
    Validate(&'a str),
    Inject(&'a str),
    Threshold(u8),
    Submit {
        xml: &'a str,
        key: Uuid,
        deadline: Instant,
    },
}

// Published default limits apply across companies sharing the same IP.
static PACER: Pacer = Pacer::new(10);
const SPACING: Duration = Duration::from_millis(334);

struct Pacer {
    connections: Semaphore,
    next: Mutex<Option<Instant>>,
}

impl Pacer {
    const fn new(limit: usize) -> Self {
        Self {
            connections: Semaphore::const_new(limit),
            next: Mutex::new(None),
        }
    }

    fn observe(&self, status: StatusCode, retry_after: Option<u64>) {
        if status == StatusCode::TOO_MANY_REQUESTS
            || (retry_after.is_some() && !status.is_success())
        {
            self.backoff(retry_after);
        }
    }

    fn backoff(&self, retry_after: Option<u64>) {
        let now = Instant::now();
        let until = now.checked_add(Duration::from_secs(retry_after.unwrap_or(1)))
            .unwrap_or_else(|| now + Duration::from_secs(u64::from(u32::MAX)));
        let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
        *next = Some(next.map_or(until, |pending| pending.max(until)));
    }

    async fn admit(&self, deadline: Option<Instant>) -> Result<SemaphorePermit<'_>, Failure> {
        loop {
            let slot = self.connections.acquire().await.map_err(|_| Failure::unavailable())?;
            // Only reserve a start when a connection is available. Another
            // caller or a 429 may have advanced the clock since we queued.
            let wake = {
                let mut next = self.next.lock().unwrap_or_else(PoisonError::into_inner);
                let now = Instant::now();
                let earliest = next.unwrap_or(now).max(now);
                let wait = earliest.duration_since(now);
                if wait > REQUEST_TIMEOUT || deadline.is_some_and(|end| earliest >= end) {
                    // Respect long Retry-After values without blocking a caller
                    // or occupying a connection for the entire interval.
                    return Err(Failure {
                        retry_after_seconds: Some(wait.as_secs() + u64::from(wait.subsec_nanos() != 0)),
                        ..Failure::unavailable()
                    });
                }
                if earliest == now {
                    *next = Some(now + SPACING);
                    return Ok(slot);
                }
                earliest
            };
            drop(slot);
            tokio::time::sleep_until(wake).await;
        }
    }
}

impl Request<'_> {
    fn accepts(self, status: StatusCode) -> bool {
        match self {
            Self::Inject(_) => status == StatusCode::CREATED,
            Self::Threshold(_) => status.is_success(),
            _ => status == StatusCode::OK,
        }
    }
}

impl<'a> Ipostar<'a> {
    pub(super) fn new(api_key: &'a str) -> Result<Self, Failure> {
        if api_key.is_empty()
            || api_key.len() > 4096
            || !api_key.bytes().all(|c| c.is_ascii_graphic())
            || api_key.starts_with("agk_")
        {
            return Err(Failure::local("A company REST API key is required"));
        }
        Ok(Self {
            api_key,
            #[cfg(test)]
            endpoint: IPOSTAR_ENDPOINT,
        })
    }

    fn url(&self, segments: &[&str]) -> Url {
        #[cfg(not(test))]
        let endpoint = IPOSTAR_ENDPOINT;
        #[cfg(test)]
        let endpoint = self.endpoint;
        let mut url = Url::parse(endpoint).expect("fixed HTTPS endpoint");
        url.path_segments_mut()
            .expect("fixed base URL")
            .extend(segments);
        url
    }

    async fn request(&self, url: Url, action: Request<'_>) -> Result<Response, Failure> {
        #[cfg(feature = "test-transport")]
        if let Ok((status, body)) = IPOSTAR_TRANSPORT.try_with(|respond| {
            let xml = match action {
                Request::Validate(xml) | Request::Inject(xml) | Request::Submit { xml, .. } => Some(xml),
                Request::Answer(body) => Some(body),
                _ => None,
            };
            respond(url.path(), xml)
        }) {
            let result = Response { status, body, replayed: false, retry_after: None };
            if !matches!(action, Request::Submit { .. } | Request::Answer(_)) && !action.accepts(status) {
                return Err(result.failure());
            }
            return Ok(result);
        }
        let deadline = match action {
            Request::Submit { deadline, .. } if Instant::now() >= deadline => {
                return Err(Failure::unavailable());
            }
            Request::Submit { deadline, .. } => Some(deadline),
            _ => None,
        };
        let mut secret =
            HeaderValue::from_str(self.api_key).map_err(|_| Failure::local("Invalid API key"))?;
        secret.set_sensitive(true);
        let method = match action {
            Request::Get | Request::Xml => Method::GET,
            Request::Threshold(_) => Method::PUT,
            _ => Method::POST,
        };
        let mut request = client()
            .request(method, url)
            .header("X-API-Key", secret)
            .timeout(REQUEST_TIMEOUT);
        let xml_response = matches!(action, Request::Xml);
        let submission = matches!(action, Request::Submit { .. } | Request::Answer(_));
        if let Request::Validate(xml) | Request::Inject(xml) | Request::Submit { xml, .. } = action {
            if xml.len() > LIMITS.bytes || xml.trim().is_empty() || xml.contains('\0') {
                return Err(Failure::local(
                    "Invalid XML input or size exceeds iPoštár limit",
                ));
            }
            request = request
                .header(CONTENT_TYPE, "application/xml")
                .body(xml.to_owned());
        }
        if let Request::Answer(body) = action {
            request = request.header(CONTENT_TYPE, "application/json").body(body.to_owned());
        }
        if let Request::Threshold(pct) = action {
            request = request.header(CONTENT_TYPE, "application/json")
                .body(serde_json::json!({"pct": pct}).to_string());
        }
        if let Request::Submit { key, .. } = action {
            request = request.header("Idempotency-Key", key.to_string());
        }
        let _slot = PACER.admit(deadline).await?;
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(Failure::unavailable());
        }
        let response = request.send().await.map_err(Failure::unreachable)?;
        let status = response.status();
        let replayed = response
            .headers()
            .get("Idempotent-Replayed")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"true"));
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        PACER.observe(status, retry_after);
        let xml = xml_response && status == StatusCode::OK;
        if xml {
            let mime = response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.split(';').next())
                .unwrap_or_default()
                .trim();
            if !["application/xml", "text/xml", "application/soap+xml"]
                .iter()
                .any(|allowed| mime.eq_ignore_ascii_case(allowed))
            {
                return Err(Failure::invalid_envelope());
            }
        }
        let body = bounded_body(response, if xml { XML_LIMIT } else { MAX_CONTROL_RESPONSE }).await;
        // A missing or unsafe diagnostic cannot turn an explicit refusal into
        // a lost submission. Keep its HTTP decision and full Retry-After.
        let body = if matches!(action, Request::Submit { .. })
            && matches!(status.as_u16(), 400 | 401 | 402 | 403 | 422 | 429 | 503)
        {
            body.ok().filter(|body| !body.contains(self.api_key)).unwrap_or_default()
        } else {
            body?
        };
        if xml
            && (body.contains('\0')
                || !body
                    .trim_start_matches('\u{feff}')
                    .trim_start()
                    .starts_with('<'))
        {
            return Err(Failure::invalid_envelope());
        }
        // Never persist a reflected key in a diagnostic, evidence or metadata.
        if body.contains(self.api_key) {
            return Err(Failure::invalid_response());
        }
        let result = Response {
            status,
            body,
            replayed,
            retry_after,
        };
        if !submission && !action.accepts(status) {
            return Err(result.failure());
        }
        Ok(result)
    }

    async fn get(&self, segments: &[&str]) -> Result<String, Failure> {
        Ok(self.request(self.url(segments), Request::Get).await?.body)
    }

    pub(super) async fn account(&self, participant: &str) -> Result<Test, Failure> {
        if !sync::valid_participant(participant) {
            return Err(Failure::account_mismatch());
        }
        self.profile(Some(participant)).await
    }

    async fn profile(&self, expected: Option<&str>) -> Result<Test, Failure> {
        // /account's profile is not fully specified. Only accept an explicit
        // Peppol identity or the account's own Slovak tax identifier.
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Identifier {
            Text(String),
            Number(u64),
        }
        impl Identifier {
            fn text(self) -> String {
                match self {
                    Self::Text(text) => text,
                    Self::Number(number) => number.to_string(),
                }
            }
        }
        #[derive(Deserialize)]
        struct Account {
            peppol_id: Option<String>,
            dic: Option<Identifier>,
            ico: Option<serde_json::Value>,
            name: Option<serde_json::Value>,
            sandbox: Option<bool>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Environment {
            Production,
            Sandbox,
        }
        #[derive(Deserialize)]
        struct Validator {
            #[serde(deserialize_with = "crate::http::enum_string")]
            environment: Environment,
        }

        let profile: Account = object(&self.get(&["account"]).await?)?;
        let participant_id = profile
            .peppol_id
            .filter(|id| !id.is_empty())
            .or_else(|| {
                profile
                    .dic
                    .map(Identifier::text)
                    .filter(|dic| dic.len() == 10 && dic.bytes().all(|b| b.is_ascii_digit()))
                    .map(|dic| format!("0245:{dic}"))
            })
            .unwrap_or_default();
        // Only discovery can report an absent ID. An entered ID still needs independent confirmation.
        if expected.is_some_and(|id| !participant_id.eq_ignore_ascii_case(id))
            || (!participant_id.is_empty() && !sync::valid_participant(&participant_id))
        {
            return Err(Failure::account_mismatch());
        }
        let sandbox = match profile.sandbox {
            Some(sandbox) => sandbox,
            None => matches!(
                object::<Validator>(&self.get(&["validator"]).await?)?.environment,
                Environment::Sandbox
            ),
        };
        let company_id = profile.ico.and_then(|value| serde_json::from_value::<Identifier>(value).ok())
            .map(Identifier::text).unwrap_or_default();
        let company_name = profile.name.and_then(|value| value.as_str().map(str::to_owned)).unwrap_or_default();
        if company_id.contains('\0') || company_name.contains('\0') {
            return Err(Failure::invalid_response());
        }
        Ok(Test {
            token_seconds: 0,
            inbox_readable: false,
            company_id,
            company_name,
            participant_id,
            sandbox: Some(sandbox),
        })
    }

    pub(super) async fn test(&self, participant: &str) -> Result<Test, Failure> {
        // Discovery may only read the account profile and environment.
        if participant.is_empty() {
            return self.profile(None).await;
        }
        let mut test = self.account(participant).await?;
        match self.inbox(None).await {
            Ok(_) => test.inbox_readable = true,
            Err(error) if error.http_status == 403 => {}
            Err(error) => return Err(error),
        }
        Ok(test)
    }

    pub(super) async fn validate(&self, xml: &str) -> Result<ValidationResult, Failure> {
        let response = self
            .request(self.url(&["validate"]), Request::Validate(xml))
            .await?;
        report::validation(&response.body).ok_or_else(Failure::invalid_report)
    }

    pub(super) async fn send(
        &self,
        metadata: &Metadata,
        xml: &str,
        key: Uuid,
        deadline: Instant,
    ) -> Outcome {
        let mut url = self.url(&["invoices"]);
        url.query_pairs_mut().append_pair("attachPdf", "false");
        let submit = Request::Submit { xml, key, deadline };
        let mut response = self.request(url.clone(), submit).await;
        // A lost answer is the only automatic replay. Reuse the exact
        // request within the user's existing reservation and deadline.
        let lost = matches!(&response, Err(failure) if failure.kind == FailureKind::Unavailable
            && failure.retry_after_seconds.is_none());
        if lost && Instant::now() < deadline {
            response = self.request(url, submit).await;
        }
        let mut outcome = match response {
            Ok(response) => response.outcome(&metadata.document_id),
            Err(failure) => {
                // The provider asked for a longer pause than one call may wait.
                // This request never left.
                let paused = failure.kind == FailureKind::Unavailable && failure.retry_after_seconds.is_some();
                let mut outcome = failure.outcome();
                if paused {
                    outcome.status = DeliveryStatus::Rejected;
                    outcome.issue = Some(SubmissionIssue::RateLimit);
                }
                outcome
            }
        };
        if outcome.issue == Some(SubmissionIssue::DuplicateUnverified)
            && !outcome.provider_document_id.is_empty()
        {
            match self.outgoing_xml(&outcome.provider_document_id).await {
                Ok(original) if original == xml => {
                    // The XML confirms handover, not the current delivery state.
                    // Ordinary tracking will read that from the original ID.
                    outcome.status = DeliveryStatus::Accepted;
                    outcome.issue = None;
                    outcome.response.clear();
                }
                Ok(_) => {
                    outcome.status = DeliveryStatus::Rejected;
                    outcome.issue = Some(SubmissionIssue::NumberTaken);
                }
                Err(failure) => outcome.retry_after_seconds = failure.retry_after_seconds.or(outcome.retry_after_seconds),
            }
        }
        if lost { outcome.after_lost_answer() } else { outcome }
    }
}
