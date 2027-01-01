use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Ipostar, PACER, REQUEST_TIMEOUT, Request, object, sync};
use crate::{
    Direction, Failure, Provider,
    http::{bounded_bytes, contains_nul},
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

    /// The postman says itself that it has no such document. Any other failure
    /// proves nothing.
    pub async fn lacks_document(&self, id: &str) -> bool {
        matches!(self.inbox_detail(id).await, Err(failure) if matches!(failure.http_status, 404 | 410))
    }

    pub async fn invoice_warnings(&self, id: &str) -> Result<Option<Vec<InvoiceWarning>>, Failure> {
        Ok(warnings(self.inbox_detail(id).await?.get("warnings")))
    }

    /// Who downloaded the document is part of `downloads`, but the guide names no fields of its rows.
    pub async fn download_state(&self, id: &str) -> Result<DownloadState, Failure> {
        let detail = self.inbox_detail(id).await?;
        Ok(DownloadState { read: detail["read"].as_bool(), downloaded: detail["downloaded"].as_bool() })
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
        provider.pdf(direction, id, source).await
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
                PdfSource::Auto => "auto",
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
        let _slot = PACER.admit().await?;
        let response = self
            .client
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
