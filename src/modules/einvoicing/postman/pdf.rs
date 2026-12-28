use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing::{self as api, get_invoice_pdf_request::Document};
use digital_postman::{Direction, DownloadState, PdfSource};
use tonic::Status;

use super::super::received_files::{self, File};
use super::{authenticate, changed, provider_failed, service};

pub(in crate::modules::einvoicing) async fn get(
    db: &DatabaseContext,
    input: &api::GetInvoicePdfRequest,
) -> Result<api::InvoicePdf, Status> {
    let source = match input.source() {
        api::PdfSource::Unspecified => {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-pdf-source"));
        }
        api::PdfSource::Auto => PdfSource::Auto,
        api::PdfSource::Embedded => PdfSource::Embedded,
        api::PdfSource::Generated => PdfSource::Generated,
    };
    let (schema, channel) = service::load_channel(db, &input.profile_name, &input.channel).await?;
    let document = input.document.ok_or_else(changed)?;
    // The saved copy needs neither the postman nor its key.
    if let Document::InboxId(id) = document
        && let Some(pdf) = received_files::pdf(db, schema, &channel, id, source).await?
    {
        return Ok(api::InvoicePdf { source: input.source, pdf });
    }
    if !channel.protocol.postman().capabilities().pdf {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-pdf-unsupported"));
    }
    let (remote, digest, direction) = match document {
        Document::InboxId(id) => {
            (receipt(db, schema, &channel, id).await?, None, Direction::Incoming)
        }
        Document::DeliveryId(id) => {
            // Validate the saved destination before disclosing even the remote ID.
            let (remote, digest) = sqlx::query_as::<_, (String, String)>(
                "SELECT d.provider_document_id, d.document_sha256
                 FROM einvoicing_deliveries d
                 JOIN einvoicing_channels c ON c.schema_id = d.schema_id AND c.id = d.channel_id
                 WHERE d.schema_id = $1 AND d.channel_id = $2 AND d.id = $3 AND d.provider_document_id <> ''
                   AND d.route->>'protocol' = c.protocol AND d.route->>'endpoint' = c.endpoint
                   AND lower(d.route->>'participant_id') = lower(c.participant_id) AND d.sandbox = c.sandbox",
            ).bind(schema).bind(channel.id).bind(id).fetch_optional(db.pool()).await
                .map_err(crate::error::database)?.ok_or_else(super::wrong_account)?;
            (remote, Some(digest), Direction::Outgoing)
        }
    };
    let (provider, _) = authenticate(db, &input.profile_name, schema, &channel).await?;
    // A duplicate reference may return the ID of an unrelated submission.
    if direction == Direction::Outgoing {
        let xml = provider
            .outgoing_xml(&remote)
            .await
            .map_err(provider_failed)?;
        if Some(crate::digest::sha256_hex(xml.as_bytes())) != digest {
            return Err(super::wrong_account());
        }
    }
    let file = provider
        .pdf(direction, &remote, source)
        .await
        .map_err(|error| match error.kind {
            digital_postman::FailureKind::TooLarge => crate::i18n::status_args(
                tonic::Code::ResourceExhausted, "server-postman-pdf-size", &[("limit", "16".into())],
            ),
            digital_postman::FailureKind::InvalidResponse => crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-pdf-unreadable"),
            _ if error.http_status == 404 && source == PdfSource::Embedded => {
                crate::i18n::status(tonic::Code::NotFound, "server-postman-pdf-missing")
            }
            _ => provider_failed(error),
        })?;
    if let Document::InboxId(id) = document {
        received_files::keep(db, id, File::Pdf(source, &file.bytes)).await;
    }
    Ok(api::InvoicePdf {
        source: match file.source {
            PdfSource::Embedded => api::PdfSource::Embedded,
            PdfSource::Generated => api::PdfSource::Generated,
            PdfSource::Auto => api::PdfSource::Auto,
        }
        .into(),
        pdf: file.bytes,
    })
}

pub(in crate::modules::einvoicing) async fn envelope(
    db: &DatabaseContext,
    input: &api::GetReceivedDocumentRequest,
) -> Result<api::ReceivedEnvelope, Status> {
    let (schema, channel) = service::load_channel(db, &input.profile_name, &input.channel).await?;
    if let Some(xml) = received_files::envelope(db, schema, &channel, input.id).await? {
        return Ok(api::ReceivedEnvelope { xml });
    }
    if !channel.protocol.postman().capabilities().received_envelope {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-envelope-unsupported"));
    }
    let remote = receipt(db, schema, &channel, input.id).await?;
    let (provider, _) = authenticate(db, &input.profile_name, schema, &channel).await?;
    let xml = provider.received_envelope(&remote).await.map_err(provider_failed)?;
    received_files::keep(db, input.id, File::Envelope(&xml)).await;
    Ok(api::ReceivedEnvelope { xml })
}

/// When the postman can not say, because it no longer has the document or can
/// not be asked, the state it listed last counts.
pub(in crate::modules::einvoicing) async fn downloads(
    db: &DatabaseContext,
    input: &api::GetReceivedDocumentRequest,
) -> Result<api::DownloadHistory, Status> {
    let (schema, channel) = service::load_channel(db, &input.profile_name, &input.channel).await?;
    if !channel.protocol.postman().capabilities().download_history {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-downloads-unsupported"));
    }
    let saved = download_state(db, schema, &channel, input.id).await?;
    let asked = async {
        let remote = receipt(db, schema, &channel, input.id).await?;
        let (provider, _) = authenticate(db, &input.profile_name, schema, &channel).await?;
        provider.download_state(&remote).await.map_err(provider_failed)
    };
    let state = match asked.await {
        Ok(state) => DownloadState {
            read: state.read.or(saved.read),
            downloaded: state.downloaded.or(saved.downloaded),
        },
        Err(_) if saved.read.is_some() || saved.downloaded.is_some() => saved,
        Err(error) => return Err(error),
    };
    Ok(api::DownloadHistory { read: state.read, downloaded: state.downloaded })
}

/// What the postman last told about the downloads of this very document.
async fn download_state(
    db: &DatabaseContext,
    schema: i64,
    channel: &super::Channel,
    id: i64,
) -> Result<DownloadState, Status> {
    let saved = sqlx::query_scalar::<_, Option<serde_json::Value>>(
        "SELECT metadata->'downloadState' FROM e_inbox WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    ).bind(schema).bind(channel.id).bind(id)
        .fetch_optional(db.pool()).await.map_err(crate::error::database)?.ok_or_else(super::wrong_account)?;
    Ok(saved.and_then(|v| serde_json::from_value(v).ok()).unwrap_or_default())
}

/// The postman's number of a document, only for the participant it came to.
async fn receipt(
    db: &DatabaseContext,
    schema: i64,
    channel: &super::Channel,
    id: i64,
) -> Result<String, Status> {
    sqlx::query_scalar(
        "SELECT provider_document_id FROM e_inbox
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3
           AND lower(receiver) = lower($4) AND provider_document_id <> ''",
    ).bind(schema).bind(channel.id).bind(id).bind(&channel.participant_id)
        .fetch_optional(db.pool()).await.map_err(crate::error::database)?.ok_or_else(super::wrong_account)
}
