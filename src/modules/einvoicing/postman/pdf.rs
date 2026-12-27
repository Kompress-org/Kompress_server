use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing::{self as api, get_invoice_pdf_request::Document};
use digital_postman::{Direction, PdfSource};
use tonic::Status;

use super::{authenticate, changed, provider_failed, service};

pub(in crate::modules::einvoicing) async fn get(
    db: &DatabaseContext,
    input: &api::GetInvoicePdfRequest,
) -> Result<api::InvoicePdf, Status> {
    let source = match input.source() {
        api::PdfSource::Unspecified => {
            return Err(Status::invalid_argument("Choose a PDF source."));
        }
        api::PdfSource::Auto => PdfSource::Auto,
        api::PdfSource::Embedded => PdfSource::Embedded,
        api::PdfSource::Generated => PdfSource::Generated,
    };
    let (schema, channel) = service::load_channel(db, &input.profile_name, &input.channel).await?;
    let (id, direction, query) = match input.document.ok_or_else(changed)? {
        Document::InboxId(id) => (
            id,
            Direction::Incoming,
            "SELECT provider_document_id, NULL::text FROM e_inbox
            WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
        ),
        Document::DeliveryId(id) => (
            id,
            Direction::Outgoing,
            "SELECT provider_document_id, document_sha256 FROM einvoicing_deliveries
            WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
        ),
    };
    let (remote, digest) = sqlx::query_as::<_, (String, Option<String>)>(query)
        .bind(schema)
        .bind(channel.id)
        .bind(id)
        .fetch_optional(db.pool())
        .await
        .map_err(crate::error::database)?
        .filter(|(remote, _)| !remote.is_empty())
        .ok_or_else(|| Status::not_found("No PDF is available for this invoice."))?;
    let (provider, _) = authenticate(db, &input.profile_name, schema, &channel).await?;
    if !provider.capabilities().pdf {
        return Err(Status::failed_precondition(
            "This postman does not provide PDFs.",
        ));
    }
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
            digital_postman::FailureKind::TooLarge => Status::resource_exhausted(
                "This PDF exceeds 16 MiB. Open it in the provider’s portal.",
            ),
            digital_postman::FailureKind::InvalidResponse => Status::failed_precondition(
                "The postman returned an unreadable PDF. Try another source.",
            ),
            _ if error.http_status == 404 && source == PdfSource::Embedded => {
                Status::not_found("There is no embedded PDF. Choose the generated PDF.")
            }
            _ => provider_failed(error),
        })?;
    Ok(api::InvoicePdf {
        source: match file.source {
            PdfSource::Embedded => api::PdfSource::Embedded,
            PdfSource::Generated => api::PdfSource::Generated,
            PdfSource::Auto => return Err(changed()),
        }
        .into(),
        pdf: file.bytes,
    })
}

pub(in crate::modules::einvoicing) async fn downloads(
    db: &DatabaseContext,
    input: &api::GetReceivedDocumentRequest,
) -> Result<api::DownloadHistory, Status> {
    let (schema, channel) = service::load_channel(db, &input.profile_name, &input.channel).await?;
    let (remote, saved) = sqlx::query_as::<_, (String, Option<serde_json::Value>)>(
        "SELECT provider_document_id, metadata->'downloadState' FROM e_inbox
         WHERE schema_id = $1 AND channel_id = $2 AND id = $3",
    ).bind(schema).bind(channel.id).bind(input.id).fetch_optional(db.pool()).await
        .map_err(crate::error::database)?.ok_or_else(changed)?;
    let saved: digital_postman::DownloadState = saved.and_then(|v| serde_json::from_value(v).ok()).unwrap_or_default();
    let (provider, _) = authenticate(db, &input.profile_name, schema, &channel).await?;
    if !provider.capabilities().download_history {
        return Err(Status::failed_precondition("This postman does not provide download history."));
    }
    let history = provider.download_history(&remote).await.map_err(provider_failed)?;
    Ok(api::DownloadHistory {
        read: history.state.read.or(saved.read),
        downloaded: history.state.downloaded.or(saved.downloaded),
        downloads: history.downloads.into_iter().map(|item| api::Download {
            at: item.at.map(|at| at.to_string()), source: item.source, actor: item.actor,
        }).collect(),
        incomplete: history.incomplete,
    })
}
