//! Our own copies of the files a postman can show about a received document.
//! Once saved, a file is read from the database alone. The postman may have
//! deleted the document, the key may be dead and the connection off.

pub(super) mod background;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use common::proto::kompress::einvoicing::{self as api, CopyKind, CopyState};
use digital_postman::PdfSource;
use sqlx::PgConnection;
use tonic::Status;

use super::protocol::Protocol;
use super::received::{CAC, CBC};
use super::storage::Channel;
use super::ubl::Node;
use crate::db::DatabaseContext;
use crate::digest::sha256_hex;
use crate::modules::xml;

const KINDS: [CopyKind; 2] = [CopyKind::Pdf, CopyKind::Envelope];

fn offered(protocol: Protocol) -> Vec<CopyKind> {
    let capabilities = protocol.postman().capabilities();
    KINDS
        .into_iter()
        .filter(|kind| match kind {
            CopyKind::Pdf => capabilities.pdf,
            CopyKind::Envelope => capabilities.received_envelope,
            CopyKind::Unspecified => false,
        })
        .collect()
}

/// The saved file, exactly as it came. It must belong to this profile, channel
/// and row, but needs no postman, no key and no current participant ID.
async fn saved(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    id: i64,
    kind: CopyKind,
    source: Option<api::PdfSource>,
) -> Result<Option<Vec<u8>>, Status> {
    let found = sqlx::query_as::<_, (Vec<u8>, String)>(
        "SELECT saved.content, saved.sha256
         FROM einvoicing_received_copies saved JOIN e_inbox inbox ON inbox.id = saved.inbox_id
         WHERE inbox.schema_id = $1 AND inbox.channel_id = $2 AND inbox.id = $3 AND saved.kind = $4
           AND saved.content IS NOT NULL AND ($5::INTEGER IS NULL OR saved.source = $5)",
    )
    .bind(schema)
    .bind(channel.id)
    .bind(id)
    .bind(kind as i32)
    .bind(source.map(|source| source as i32))
    .fetch_optional(db.pool())
    .await
    .map_err(crate::error::database)?;
    let Some((content, digest)) = found else {
        return Ok(None);
    };
    if sha256_hex(&content) != digest {
        return Err(crate::error::data_loss(
            "Saved file of a received invoice digest mismatch",
        ));
    }
    Ok(Some(content))
}

/// Whoever asks for the supplier's own or the generated PDF gets no other one.
pub(super) async fn pdf(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    id: i64,
    source: PdfSource,
) -> Result<Option<Vec<u8>>, Status> {
    let source = match source {
        PdfSource::Auto => None,
        PdfSource::Embedded => Some(api::PdfSource::Embedded),
        PdfSource::Generated => Some(api::PdfSource::Generated),
    };
    saved(db, schema, channel, id, CopyKind::Pdf, source).await
}

pub(super) async fn envelope(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
    id: i64,
) -> Result<Option<String>, Status> {
    let content = saved(db, schema, channel, id, CopyKind::Envelope, None).await?;
    content
        .map(String::from_utf8)
        .transpose()
        .map_err(crate::error::data_loss)
}

/// Keeps what a person just got from the postman. They have the file either
/// way, so a failure here only leaves the copying to the background.
pub(super) async fn keep(db: &DatabaseContext, id: i64, file: File<'_>) {
    if let Err(error) = store(db, id, file).await {
        tracing::warn!(id, code = ?error.code(), "Could not keep a file of a received invoice");
    }
}

#[derive(Clone, Copy)]
pub(super) enum File<'a> {
    /// With the source it was asked for.
    Pdf(PdfSource, &'a [u8]),
    Envelope(&'a str),
}

/// A saved copy is never replaced. Only a finished document gets one, because
/// the reference locks its row and a receive skips a locked row.
async fn store(db: &DatabaseContext, id: i64, file: File<'_>) -> Result<(), Status> {
    let (kind, content, source) = match file {
        File::Envelope(xml) => (CopyKind::Envelope, xml.as_bytes(), None),
        File::Pdf(asked, pdf) => {
            let xml = sqlx::query_scalar::<_, String>("SELECT xml FROM e_inbox WHERE id = $1")
                .bind(id)
                .fetch_one(db.pool())
                .await
                .map_err(crate::error::database)?;
            let Some(source) = source_of(&xml, asked, pdf) else {
                return Ok(());
            };
            (CopyKind::Pdf, pdf, Some(source as i32))
        }
    };
    sqlx::query(
        "INSERT INTO einvoicing_received_copies (inbox_id, kind, content, sha256, source, saved_at)
         SELECT inbox.id, $2::INTEGER, $3::BYTEA, $4::TEXT, $5::INTEGER, CURRENT_TIMESTAMP
         FROM e_inbox inbox WHERE inbox.id = $1 AND inbox.settled_at IS NOT NULL
         ON CONFLICT (inbox_id, kind) DO UPDATE
         SET content = EXCLUDED.content, sha256 = EXCLUDED.sha256, source = EXCLUDED.source, saved_at = EXCLUDED.saved_at,
             failure = '', failures = 0, retry_at = NULL
         WHERE einvoicing_received_copies.content IS NULL",
    )
    .bind(id).bind(kind as i32).bind(content).bind(sha256_hex(content)).bind(source)
    .execute(db.pool()).await.map_err(crate::error::database)?;
    Ok(())
}

/// The PDF of a document is the supplier's own one, else one the postman makes
/// from its template. The postman does not say which it sent, the stored XML
/// does. None: a generated one was asked for although the supplier sent their
/// own, so it is not the PDF of this document.
fn source_of(xml: &str, asked: PdfSource, pdf: &[u8]) -> Option<api::PdfSource> {
    let own = || supplier_pdfs(xml);
    match asked {
        PdfSource::Embedded => Some(api::PdfSource::Embedded),
        PdfSource::Auto if own().iter().any(|own| own == pdf) => Some(api::PdfSource::Embedded),
        PdfSource::Auto => Some(api::PdfSource::Generated),
        PdfSource::Generated => own().is_empty().then_some(api::PdfSource::Generated),
    }
}

fn supplier_pdfs(xml: &str) -> Vec<Vec<u8>> {
    let Ok(document) = xml::parse(xml) else {
        return Vec::new();
    };
    Node(&document)
        .children(CAC, "AdditionalDocumentReference")
        .flat_map(|reference| reference.children(CAC, "Attachment"))
        .flat_map(|attachment| attachment.children(CBC, "EmbeddedDocumentBinaryObject"))
        .filter_map(|file| {
            let text = file
                .0
                .text
                .bytes()
                .filter(|byte| !byte.is_ascii_whitespace())
                .collect::<Vec<_>>();
            data_encoding::BASE64.decode(&text).ok()
        })
        .filter(|file| file.starts_with(b"%PDF-"))
        .collect()
}

/// Notes why a file was not copied. Each failure in a row waits twice as long,
/// from ten minutes to a week. A lasting one is not asked for again.
async fn note_failure(
    db: &DatabaseContext,
    id: i64,
    kind: CopyKind,
    reason: &str,
    lasting: bool,
) -> Result<(), Status> {
    sqlx::query(
        "INSERT INTO einvoicing_received_copies (inbox_id, kind, failure, failures, retry_at)
         VALUES ($1, $2, $3, 1, CASE WHEN NOT $4::BOOLEAN THEN CURRENT_TIMESTAMP + INTERVAL '10 minutes' END)
         ON CONFLICT (inbox_id, kind) DO UPDATE
         SET failure = EXCLUDED.failure, failures = einvoicing_received_copies.failures + 1,
             retry_at = CASE WHEN NOT $4::BOOLEAN THEN CURRENT_TIMESTAMP + LEAST(
                 INTERVAL '7 days', INTERVAL '10 minutes' * power(2, LEAST(einvoicing_received_copies.failures, 10))) END
         WHERE einvoicing_received_copies.content IS NULL",
    )
    .bind(id).bind(kind as i32).bind(reason).bind(lasting)
    .execute(db.pool()).await.map_err(crate::error::database)?;
    Ok(())
}

/// Where the copies of some documents stand. The files themselves stay put.
pub(super) struct States(BTreeMap<(i64, i32), CopyState>);

impl States {
    pub async fn load(connection: &mut PgConnection, ids: &[i64]) -> Result<Self, Status> {
        let rows = sqlx::query_as::<_, (i64, i32, bool, bool)>(
            "SELECT inbox_id, kind, content IS NOT NULL, retry_at IS NOT NULL
             FROM einvoicing_received_copies WHERE inbox_id = ANY($1)",
        )
        .bind(ids)
        .fetch_all(connection)
        .await
        .map_err(crate::error::database)?;
        let state = |saved, retried| match (saved, retried) {
            (true, _) => CopyState::Saved,
            (false, true) => CopyState::Waiting,
            (false, false) => CopyState::Unavailable,
        };
        Ok(Self(
            rows.into_iter()
                .map(|(id, kind, saved, retried)| ((id, kind), state(saved, retried)))
                .collect(),
        ))
    }

    /// `asked`: the postman of the document can still be asked for files.
    pub fn of(&self, id: i64, protocol: Protocol, asked: bool) -> Vec<api::SavedCopy> {
        let offered = offered(protocol);
        KINDS
            .into_iter()
            .map(|kind| {
                let state = match self.0.get(&(id, kind as i32)) {
                    Some(CopyState::Saved) => CopyState::Saved,
                    Some(state) if asked => *state,
                    None if asked && offered.contains(&kind) => CopyState::Waiting,
                    _ => CopyState::Unavailable,
                };
                api::SavedCopy {
                    kind: kind.into(),
                    state: state.into(),
                }
            })
            .collect()
    }
}
