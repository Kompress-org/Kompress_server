use std::num::NonZeroU64;

use jiff::{Timestamp, civil::Date};
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Ipostar, PACER, REQUEST_TIMEOUT, Request, object, sync};
use crate::{
    Direction, Failure, Provider,
    http::{bounded_bytes, client, contains_nul},
};

pub(super) mod account;
pub use account::*;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(from = "String", into = "String")]
pub enum WarningCode {
    IbanChanged,
    NewSupplier,
    SenderMismatch,
    Unknown(String),
}

impl From<String> for WarningCode {
    fn from(code: String) -> Self {
        match code.as_str() {
            "iban_changed" => Self::IbanChanged,
            "new_supplier" => Self::NewSupplier,
            "sender_mismatch" => Self::SenderMismatch,
            _ => Self::Unknown(code),
        }
    }
}

impl From<WarningCode> for String {
    fn from(code: WarningCode) -> Self {
        match code {
            WarningCode::IbanChanged => "iban_changed".into(),
            WarningCode::NewSupplier => "new_supplier".into(),
            WarningCode::SenderMismatch => "sender_mismatch".into(),
            WarningCode::Unknown(value) => value,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InvoiceWarning {
    pub code: WarningCode,
    pub message: String,
}

// A malformed advisory must never prevent receipt of the invoice.
pub(super) fn warnings(input: Option<&Value>) -> Option<Vec<InvoiceWarning>> {
    let list = input?.as_array()?;
    let warnings: Vec<_> = list
        .iter()
        .filter(|row| row.is_object() && !contains_nul(row))
        .filter_map(|row| serde_json::from_value(row.clone()).ok())
        .collect();
    (list.is_empty() || !warnings.is_empty()).then_some(warnings)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccessPoint {
    pub name: Option<String>,
    pub peppol_certificate: Option<String>,
    pub host: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Participant {
    pub peppol_id: String,
    pub registered: Option<bool>,
    pub receives_invoices: Option<bool>,
    pub access_point: Option<AccessPoint>,
    pub name: Option<String>,
    pub country: Option<String>,
    pub registered_on: Option<Date>,
    pub checked_at: Timestamp,
}

#[derive(Debug, Deserialize)]
pub struct Injection {
    pub id: NonZeroU64,
    pub message_id: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PdfSource {
    Auto,
    Embedded,
    Generated,
}

#[derive(Debug)]
pub struct Pdf {
    pub source: PdfSource,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize)]
pub struct DownloadState {
    pub read: Option<bool>,
    pub downloaded: Option<bool>,
}

#[derive(Debug)]
pub struct Download {
    pub at: Option<Timestamp>,
    pub source: Option<String>,
    pub actor: Option<String>,
}

#[derive(Debug)]
pub struct DownloadHistory {
    pub state: DownloadState,
    pub downloads: Vec<Download>,
    pub incomplete: bool,
}

pub const PDF_LIMIT: usize = 16 * 1024 * 1024;

impl Provider<'_> {
    pub(super) async fn inbox_detail(&self, id: &str) -> Result<Value, Failure> {
        let provider = self.native()?;
        let mut url = provider.url(&["inbox", sync::provider_id(id)?]);
        url.query_pairs_mut().append_pair("silentDownload", "true");
        let body: Value = object(&provider.request(url, Request::Get).await?.body)?;
        if body["id"].as_u64().map(|n| n.to_string()).as_deref() != Some(id) {
            return Err(Failure::invalid_response());
        }
        Ok(body)
    }

    pub async fn invoice_warnings(&self, id: &str) -> Result<Option<Vec<InvoiceWarning>>, Failure> {
        Ok(warnings(self.inbox_detail(id).await?.get("warnings")))
    }

    pub async fn download_history(&self, id: &str) -> Result<DownloadHistory, Failure> {
        let detail = self.inbox_detail(id).await?;
        let state = DownloadState {
            read: detail["read"].as_bool(),
            downloaded: detail["downloaded"].as_bool(),
        };
        let mut incomplete = !detail["downloads"].is_array();
        let mut downloads = Vec::new();
        for row in detail["downloads"].as_array().into_iter().flatten() {
            let text = |keys: &[&str]| keys.iter().find_map(|key| row[*key].as_str())
                .filter(|s| !s.contains("ipk_") && !s.contains("agk_") && !s.contains('\0') && s.len() <= 256)
                .map(str::to_owned);
            let at = text(&["at", "downloaded_at", "downloadedAt"]).and_then(|s| s.parse().ok());
            let source = text(&["source", "via"]);
            let actor = text(&["actor", "user", "downloadedBy", "downloaded_by"]);
            incomplete |= at.is_none() || (source.is_none() && actor.is_none());
            if at.is_some() || source.is_some() || actor.is_some() {
                downloads.push(Download { at, source, actor });
            }
        }
        downloads.sort_by_key(|row| std::cmp::Reverse(row.at));
        Ok(DownloadHistory { state, downloads, incomplete })
    }

    pub async fn participant(&self, id: &str) -> Result<Participant, Failure> {
        let id = id.trim();
        let dic = id.strip_prefix("SK").unwrap_or(id);
        let canonical = if dic.len() == 10 && dic.bytes().all(|c| c.is_ascii_digit()) {
            format!("0245:{dic}")
        } else if id.len() <= 256 && sync::valid_participant(id) {
            id.to_owned()
        } else {
            return Err(Failure::local("Enter a Peppol ID or Slovak tax number."));
        };
        let answer: Participant = object(&self.native()?.get(&["participants", id]).await?)?;
        if !answer.peppol_id.eq_ignore_ascii_case(&canonical) {
            return Err(Failure::invalid_response());
        }
        Ok(answer)
    }

    pub async fn inject(&self, participant: &str, xml: &str) -> Result<Injection, Failure> {
        let provider = self.native()?;
        if provider.account(participant).await?.sandbox != Some(true) {
            return Err(Failure::local(
                "Use a sandbox account to add test invoices.",
            ));
        }
        let reply = provider
            .request(provider.url(&["sandbox", "inbox"]), Request::Inject(xml))
            .await?;
        let answer: Injection = object(&reply.body)?;
        if answer.message_id.is_empty() || answer.message_id.contains('\0') {
            return Err(Failure::invalid_response());
        }
        Ok(answer)
    }

    pub async fn set_threshold(&self, pct: u8) -> Result<(), Failure> {
        let provider = self.native()?;
        if pct > 100 {
            return Err(Failure::local("Enter a percentage from 0 to 100."));
        }
        provider
            .request(
                provider.url(&["account", "notify-threshold"]),
                Request::Threshold(pct),
            )
            .await?;
        Ok(())
    }

    pub async fn pdf(
        &self,
        direction: Direction,
        id: &str,
        source: PdfSource,
    ) -> Result<Pdf, Failure> {
        let provider = self.native()?;
        sync::provider_id(id)?;
        // Auto has no documented source header. Probe embedded first to label
        // the actual file, and fall back only when that file is absent.
        if source == PdfSource::Auto {
            match provider.pdf(direction, id, PdfSource::Embedded).await {
                Err(error) if error.http_status == 404 => {
                    provider.pdf(direction, id, PdfSource::Generated).await
                }
                result => result,
            }
        } else {
            provider.pdf(direction, id, source).await
        }
    }
}

impl Ipostar<'_> {
    async fn pdf(&self, direction: Direction, id: &str, source: PdfSource) -> Result<Pdf, Failure> {
        let collection = match direction {
            Direction::Incoming => "inbox",
            Direction::Outgoing => "invoices",
        };
        let mut url = self.url(&[collection, id, "pdf"]);
        if direction == Direction::Incoming {
            url.query_pairs_mut().append_pair("silentDownload", "true");
        }
        url.query_pairs_mut().append_pair(
            "source",
            match source {
                PdfSource::Embedded => "embedded",
                PdfSource::Generated => "generated",
                PdfSource::Auto => unreachable!(),
            },
        );
        #[cfg(feature = "test-transport")]
        if let Ok((status, body)) = super::IPOSTAR_TRANSPORT.try_with(|respond| respond(url.path(), None)) {
            if status != StatusCode::OK {
                return Err(Failure::http(status, None, None, None));
            }
            return self.pdf_bytes(source, body.into_bytes());
        }
        let mut secret =
            HeaderValue::from_str(self.api_key).map_err(|_| Failure::account_mismatch())?;
        secret.set_sensitive(true);
        let _slot = PACER.admit(None).await?;
        let response = client()
            .get(url)
            .header("X-API-Key", secret)
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(Failure::unreachable)?;
        let status = response.status();
        let retry = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok()?.parse().ok());
        PACER.observe(status, retry);
        if status != StatusCode::OK {
            return Err(Failure::http(status, None, None, retry));
        }
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()?.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/pdf"))
        {
            return Err(Failure::invalid_response());
        }
        self.pdf_bytes(source, bounded_bytes(response, PDF_LIMIT).await?)
    }

    fn pdf_bytes(&self, source: PdfSource, bytes: Vec<u8>) -> Result<Pdf, Failure> {
        if bytes.len() > PDF_LIMIT {
            return Err(Failure::too_large());
        }
        if !bytes.starts_with(b"%PDF-")
            || bytes
                .windows(self.api_key.len())
                .any(|s| s == self.api_key.as_bytes())
        {
            return Err(Failure::invalid_response());
        }
        Ok(Pdf { source, bytes })
    }
}
