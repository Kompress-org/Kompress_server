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

use crate::http::{JsonObject, MAX_CONTROL_RESPONSE, bounded_body, client, contains_nul};
use crate::{Failure, InboxItem, Page, Test};
use sha2::{Digest, Sha256};

/// The largest page the receive listing gives.
const PAGE_SIZE: &str = "100";
// Bound the JSON envelope as it arrives, before allocating a decoded XML tree.
const MAX_ENVELOPE: usize = 109 * 1024 * 1024;
/// A token is renewed this long before it expires.
const TOKEN_MARGIN: Duration = Duration::from_secs(60);

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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
        limit: usize,
        build: impl Fn(RequestBuilder) -> RequestBuilder,
    ) -> Result<(StatusCode, String), Failure> {
        let mut renewed = false;
        loop {
            let token = self.token().await?;
            let request = build(
                self.request(method.clone(), url.clone())?
                    .bearer_auth(&token),
            );
            let response = request.send().await.map_err(Failure::unreachable)?;
            let status = response.status();
            if status == StatusCode::UNAUTHORIZED && !renewed {
                self.forget();
                renewed = true;
                continue;
            }
            let body = bounded_body(
                response,
                if status.is_success() {
                    limit
                } else {
                    MAX_CONTROL_RESPONSE
                },
            )
            .await?;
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
            .call(method, url, limit, |request| {
                request.header("X-Peppol-Participant-Id", participant)
            })
            .await?;
        if !status.is_success() {
            return Err(Failure::answered(status, &body));
        }
        Ok(body)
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
                approval_at: None,
                received_at: None,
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
    use super::{bounded_body, received_payload};
    use crate::http::inbox_body;

    #[test]
    fn checksums_are_lowercase_hex_with_leading_zeros() {
        assert_eq!(
            sha256_hex(b"286"),
            "00328ce57bbc14b33bd6695bc8eb32cdf2fb5f3a7d89ec14a42825e15d39df60"
        );
    }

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
                        provider.url(&["document", "receive"]).unwrap()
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
