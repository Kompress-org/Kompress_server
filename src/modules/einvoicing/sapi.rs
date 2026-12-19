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

use super::storage::DeliveryStatus;
use super::transport::{Outcome, client, truncate};
use crate::modules::xml::XmlElement;

const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
/// The largest page the receive listing gives.
const PAGE_SIZE: &str = "100";
/// Pages read per receive, so one receive stays bounded.
const MAX_PAGES: usize = 20;
/// A token is renewed this long before it expires.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);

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
        let body = response.text().await.map_err(Failure::unreachable)?;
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
        deadline: Option<tokio::time::Instant>,
        build: impl Fn(RequestBuilder) -> RequestBuilder,
    ) -> Result<(StatusCode, String), Failure> {
        let mut renewed = false;
        loop {
            let token = self.token().await?;
            if deadline.is_some_and(|end| tokio::time::Instant::now() >= end) {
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
            let body = if method == Method::GET && status.is_success() {
                let bytes = response.bytes().await.map_err(Failure::unreachable)?;
                inbox_body(bytes.into())?
            } else {
                response.text().await.map_err(Failure::unreachable)?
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
    ) -> Result<String, Failure> {
        let (status, body) = self
            .call(method, url, None, |request| {
                request.header("X-Peppol-Participant-Id", participant)
            })
            .await?;
        if !status.is_success() {
            return Err(Failure::answered(status, &body));
        }
        Ok(body)
    }

    async fn json_as(&self, method: Method, url: Url, participant: &str) -> Result<Value, Failure> {
        let body = self.call_as(method, url, participant).await?;
        serde_json::from_str(&body)
            .map_err(|error| Failure::local(format!("the answer is not JSON: {error}")))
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
                self.call(Method::POST, url, Some(deadline), |request| {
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
        let (status_of, provider_document_id) = match serde_json::from_str::<SendAnswer>(&body) {
            Ok(answer) => (
                match answer.status.as_str() {
                    "ACCEPTED" if !answer.provider_document_id.is_empty() => {
                        DeliveryStatus::Accepted
                    }
                    "REJECTED" => DeliveryStatus::Rejected,
                    _ => DeliveryStatus::Unconfirmed,
                },
                answer.provider_document_id,
            ),
            Err(_) => (DeliveryStatus::Unconfirmed, String::new()),
        };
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
            let body = self.call_as(Method::GET, url, participant).await?;
            let page: Page = serde_json::from_str(&body).map_err(|error| {
                Failure::local(format!("the inbox answer is not SAPI-SK: {error}"))
            })?;
            ids.extend(
                page.documents
                    .into_iter()
                    .filter_map(|document| document.provider_document_id.or(document.document_id))
                    .filter(|id| !id.is_empty()),
            );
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
        let mut answer = self
            .json_as(
                Method::GET,
                self.url(&["document", "receive", id])?,
                participant,
            )
            .await?;
        let payload = answer["payload"]
            .as_str()
            .filter(|payload| !payload.is_empty())
            .ok_or_else(|| Failure::local("the document has no payload"))?
            .to_string();
        Ok((answer["metadata"].take(), payload))
    }

    /// Tells the access point the document is kept, so it is not listed again.
    pub(crate) async fn acknowledge(&self, participant: &str, id: &str) -> Result<(), Failure> {
        let url = self.url(&["document", "receive", id, "acknowledge"])?;
        self.call_as(Method::POST, url, participant)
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
    use super::inbox_body;

    #[test]
    fn inbox_preserves_utf8_and_rejects_malformed_bytes_before_parsing_json() {
        let valid = "{\"payload\":\"<Invoice>Žilina \u{fffd}</Invoice>\"}";
        assert_eq!(inbox_body(valid.as_bytes().to_vec()).unwrap(), valid);
        let malformed = b"{\"payload\":\"<Invoice>\xff</Invoice>\"}";
        assert!(inbox_body(malformed.to_vec()).is_err());
    }
}
