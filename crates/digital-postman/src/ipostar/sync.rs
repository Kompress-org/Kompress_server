use std::num::NonZeroU64;

use jiff::Timestamp;
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Ipostar, Request, object};
use crate::http::{JsonObject, contains_nul};
use crate::{
    Approval, Direction, Evidence, Failure, InboxItem, MlsStatus, Outgoing, Page, TransferStatus,
};

const LIMIT: usize = 100;

pub(super) fn valid_participant(id: &str) -> bool {
    id.split_once(':').is_some_and(|(scheme, value)| {
        scheme.len() == 4
            && scheme.bytes().all(|c| c.is_ascii_digit())
            && !value.is_empty()
            && !value.contains(char::is_whitespace)
            && !value.contains(char::is_control)
    })
}

pub(super) fn provider_id(id: &str) -> Result<&str, Failure> {
    let parsed = id
        .parse::<NonZeroU64>()
        .map_err(|_| Failure::invalid_response())?;
    if parsed.to_string() != id {
        return Err(Failure::invalid_response());
    }
    Ok(id)
}

fn valid_cursor(cursor: &str) -> bool {
    !cursor.is_empty() && cursor.len() <= 4096 && cursor.bytes().all(|b| b.is_ascii_graphic())
}

fn page<T>(
    items: Vec<T>,
    next: Option<String>,
    has_more: bool,
    cursor: Option<&str>,
) -> Result<Page<T>, Failure> {
    if items.len() > LIMIT
        || next.as_deref().is_some_and(|token| !valid_cursor(token))
        || (has_more && items.is_empty())
        || (!items.is_empty() && (next.is_none() || next.as_deref() == cursor))
    {
        return Err(Failure::invalid_response());
    }
    Ok(Page {
        items,
        next_cursor: next.or_else(|| cursor.map(str::to_owned)),
        has_more,
    })
}

#[derive(Deserialize)]
struct Change {
    id: NonZeroU64,
    invoice_ref: Option<String>,
    #[serde(deserialize_with = "crate::http::enum_string")]
    status: TransferStatus,
    error: Option<String>,
    #[serde(default, deserialize_with = "crate::http::optional_enum_string")]
    mls_status: Option<MlsStatus>,
    mls_reason: Option<String>,
    mls_at: Option<Timestamp>,
    sandbox: Option<bool>,
    updated_at: Option<Timestamp>,
}

impl Change {
    fn into_outgoing(self) -> Result<Outgoing, Failure> {
        if self.sandbox == Some(false) && self.mls_status == Some(MlsStatus::Simulated)
            || [&self.invoice_ref, &self.error, &self.mls_reason]
                .into_iter()
                .flatten()
                .any(|text| text.contains('\0'))
        {
            return Err(Failure::invalid_response());
        }
        Ok(Outgoing {
            id: self.id.to_string(),
            invoice_ref: self.invoice_ref,
            status: self.status,
            error: self.error,
            mls_status: self.mls_status,
            mls_reason: self.mls_reason,
            mls_at: self.mls_at,
            sandbox: self.sandbox,
            updated_at: self.updated_at,
        })
    }
}

impl Ipostar<'_> {
    fn changes(&self, direction: Direction, cursor: Option<&str>) -> Result<Url, Failure> {
        let mut url = match direction {
            Direction::Incoming => self.url(&["inbox"]),
            Direction::Outgoing => self.url(&["invoices"]),
        };
        {
            let mut query = url.query_pairs_mut();
            match cursor {
                Some(token) if valid_cursor(token) => query.append_pair("cursor", token),
                Some(_) => return Err(Failure::invalid_response()),
                None => query.append_pair("updatedSince", &Timestamp::UNIX_EPOCH.to_string()),
            };
            query.append_pair("limit", &LIMIT.to_string());
            match direction {
                Direction::Incoming => query.append_pair("includePending", "true"),
                Direction::Outgoing => query.append_pair("excludeDrafts", "true"),
            };
        }
        Ok(url)
    }

    pub(crate) async fn inbox(&self, cursor: Option<&str>) -> Result<Page<InboxItem>, Failure> {
        #[derive(Deserialize)]
        struct Document {
            id: NonZeroU64,
            #[serde(default, deserialize_with = "crate::http::told_enum_string")]
            approval: Option<Option<Approval>>,
            approval_at: Option<Value>,
            received_at: Option<Timestamp>,
            updated_at: Timestamp,
            warnings: Option<Value>,
            read: Option<Value>,
            downloaded: Option<Value>,
            content_deleted: Option<Value>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Listing {
            documents: Vec<JsonObject<Document>>,
            next_cursor: Option<String>,
            has_more: bool,
        }
        let url = self.changes(Direction::Incoming, cursor)?;
        let listing: Listing = object(&self.request(url, Request::Get).await?.body)?;
        let items = listing
            .documents
            .into_iter()
            .map(|JsonObject(document)| InboxItem {
                id: document.id.to_string(),
                // Only the row is left of a document without its content. That it waits, or that
                // it is outside the approvals, takes back nothing known before.
                approval: document.approval.filter(|approval| {
                    matches!(approval, Some(Approval::Approved | Approval::Rejected))
                        || document.content_deleted.as_ref().and_then(Value::as_bool) != Some(true)
                }),
                // An unreadable time is as good as none and must not stop the receive.
                approval_at: document.approval_at.as_ref().and_then(Value::as_str).and_then(|at| at.parse().ok()),
                download_state: crate::DownloadState {
                    read: document.read.and_then(|v| v.as_bool()),
                    downloaded: document.downloaded.and_then(|v| v.as_bool()),
                },
                warnings: super::services::warnings(document.warnings.as_ref()),
                received_at: document.received_at,
                updated_at: Some(document.updated_at),
            })
            .collect();
        page(items, listing.next_cursor, listing.has_more, cursor)
    }

    pub(crate) async fn outgoing(&self, cursor: Option<&str>) -> Result<Page<Outgoing>, Failure> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Listing {
            items: Vec<JsonObject<Change>>,
            next_cursor: Option<String>,
            has_more: bool,
        }
        let url = self.changes(Direction::Outgoing, cursor)?;
        let listing: Listing = object(&self.request(url, Request::Get).await?.body)?;
        let mut items = Vec::new();
        for JsonObject(change) in listing.items {
            if change.updated_at.is_none() {
                return Err(Failure::invalid_response());
            }
            items.push(change.into_outgoing()?);
        }
        page(items, listing.next_cursor, listing.has_more, cursor)
    }

    pub(crate) async fn status(&self, id: &str) -> Result<Outgoing, Failure> {
        let change: Change = object(&self.get(&["invoices", provider_id(id)?]).await?)?;
        if change.id.to_string() != id || change.sandbox.is_none() {
            return Err(Failure::invalid_response());
        }
        change.into_outgoing()
    }

    pub(crate) async fn received_envelope(&self, id: &str) -> Result<String, Failure> {
        let mut url = self.url(&["inbox", provider_id(id)?, "sbd"]);
        url.query_pairs_mut().append_pair("silentDownload", "true");
        Ok(self.request(url, Request::Xml).await?.body)
    }

    pub(crate) async fn outgoing_xml(&self, id: &str) -> Result<String, Failure> {
        let url = self.url(&["invoices", provider_id(id)?, "xml"]);
        Ok(self.request(url, Request::Xml).await?.body)
    }

    pub(crate) async fn receipt(&self, id: &str) -> Result<String, Failure> {
        let url = self.url(&["invoices", provider_id(id)?, "evidence", "receipt"]);
        Ok(self.request(url, Request::Xml).await?.body)
    }

    pub(crate) async fn evidence(
        &self,
        direction: Direction,
        id: &str,
    ) -> Result<Evidence, Failure> {
        #[derive(Deserialize)]
        struct Receipt {
            received: Option<bool>,
            sent: Option<bool>,
            xml_available: Option<bool>,
            sandbox: Option<bool>,
            message_id: Option<String>,
            ref_to_message_id: Option<String>,
            received_at: Option<Timestamp>,
            timestamp: Option<Timestamp>,
        }
        fn wire_direction<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<Direction>, D::Error> {
            match String::deserialize(input)?.as_str() {
                "inbound" => Ok(Some(Direction::Incoming)),
                "outbound" => Ok(Some(Direction::Outgoing)),
                _ => Err(serde::de::Error::custom("invalid evidence direction")),
            }
        }
        fn present_flag<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<bool>, D::Error> {
            bool::deserialize(input).map(Some)
        }
        #[derive(Deserialize)]
        struct Record {
            id: Option<NonZeroU64>,
            #[serde(default, deserialize_with = "wire_direction")]
            direction: Option<Direction>,
            sender_id: String,
            receiver_id: String,
            #[serde(default, deserialize_with = "present_flag")]
            simulated: Option<bool>,
            #[serde(default, deserialize_with = "present_flag")]
            sandbox: Option<bool>,
            receipt: Option<JsonObject<Receipt>>,
        }
        let collection = match direction {
            Direction::Incoming => "inbox",
            Direction::Outgoing => "invoices",
        };
        let raw = self
            .get(&[collection, provider_id(id)?, "evidence"])
            .await?;
        let record: Record = object(&raw)?;
        // The inbox may omit the environment. Only accept that omission
        // when the evidence itself identifies this inbound document.
        if record.id.is_some_and(|returned| returned.to_string() != id)
            || record.direction.is_some_and(|reported| reported != direction)
            || (record.simulated.is_none()
                && (record.id.is_none() || record.direction != Some(Direction::Incoming)))
            || (record.sandbox.is_some() && record.sandbox != record.simulated)
            || !valid_participant(&record.sender_id)
            || !valid_participant(&record.receiver_id)
            || contains_nul(&object::<Value>(&raw)?)
        {
            return Err(Failure::invalid_response());
        }
        let (receipt_received, receipt_xml_available) = match record.receipt {
            Some(JsonObject(receipt)) => {
                // For a failed sandbox transfer, a false receipt flag means
                // no sample was generated. The transfer is still simulated.
                let no_sample = record.direction == Some(Direction::Outgoing)
                    && record.id.is_some()
                    && record.simulated == Some(true)
                    && record.sandbox == Some(true)
                    && receipt.sandbox == Some(false)
                    && receipt.received == Some(false)
                    && receipt.xml_available == Some(false)
                    && receipt.message_id.is_none()
                    && receipt.ref_to_message_id.is_none()
                    && receipt.received_at.is_none()
                    && receipt.timestamp.is_none();
                if !no_sample && receipt.sandbox.is_some_and(|flag| Some(flag) != record.simulated) {
                    return Err(Failure::invalid_response());
                }
                match direction {
                    Direction::Outgoing => {
                        (receipt.received, receipt.xml_available.unwrap_or(false))
                    }
                    Direction::Incoming => (receipt.sent, false),
                }
            }
            None => (None, false),
        };
        if receipt_xml_available && receipt_received != Some(true) {
            return Err(Failure::invalid_response());
        }
        Ok(Evidence {
            sender_id: record.sender_id,
            receiver_id: record.receiver_id,
            simulated: record.simulated,
            receipt_received,
            receipt_xml_available,
            raw,
        })
    }

    pub(crate) async fn fetch(
        &self,
        participant: &str,
        id: &str,
    ) -> Result<(Value, String), Failure> {
        // Routing comes from the network evidence independently of the UBL.
        // Never reconstruct the sender from the untrusted invoice itself.
        let evidence = self.evidence(Direction::Incoming, id).await?;
        if !evidence.receiver_id.eq_ignore_ascii_case(participant) {
            return Err(Failure::account_mismatch());
        }
        let mut url = self.url(&["inbox", id, "xml"]);
        url.query_pairs_mut().append_pair("silentDownload", "true");
        let xml = self.request(url, Request::Xml).await?.body;
        let metadata = json!({
            "documentId":id,
            "senderParticipantId":evidence.sender_id,
            "receiverParticipantId":evidence.receiver_id,
            "evidence":object::<Value>(&evidence.raw)?,
        });
        Ok((metadata, xml))
    }
}
