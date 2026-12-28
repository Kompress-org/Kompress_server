//! The list of received documents, its search, its views and their counts.
//! Everything comes from our own database. Nobody is asked and neither an XML
//! nor a copy is loaded.

pub(super) mod details;
mod filter;
#[cfg(test)]
mod tests;

use common::proto::kompress::einvoicing::{self as api, InboxView, ReceivedKind};
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::postman::problem::Work;
use super::protocol::Protocol;
use super::received_files;
use super::{service, storage};
use crate::db::DatabaseContext;
use crate::modules::connect_tables;
use filter::{Filter, Imported};

/// Documents in a page unless the request asks for fewer; never more than
/// the maximum.
const RECEIVED_PAGE: i64 = 50;
const RECEIVED_PAGE_MAX: i64 = 200;

fn received_page_size(page_size: i32) -> i64 {
    match i64::from(page_size) {
        size if size <= 0 => RECEIVED_PAGE,
        size => size.min(RECEIVED_PAGE_MAX),
    }
}

/// Who reads the list.
pub(super) struct Reader<'a> {
    pub role: &'a str,
    /// Of the person's profile. The days of receipt are its days.
    pub timezone: &'a str,
}

pub(super) async fn page(
    db: &DatabaseContext,
    reader: &Reader<'_>,
    request: &api::ListReceivedDocumentsRequest,
) -> Result<api::ListReceivedDocumentsResponse, Status> {
    let filter = Filter::read(request, reader.timezone)?;
    let view = InboxView::try_from(request.view)
        .map_err(|_| crate::i18n::status(Code::InvalidArgument, "server-inbox-view"))?;
    let review = request
        .review
        .as_ref()
        .filter(|review| !review.connections.is_empty());
    if view == InboxView::ToImport && review.is_none() {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-inbox-review",
        ));
    }
    let limit = received_page_size(request.page_size);
    let before = (request.before_id > 0).then_some(request.before_id);
    let review = review.filter(|_| before.is_none() || view == InboxView::ToImport);

    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema_id = service::require_enabled(&mut tx, &request.profile_name).await?;
    let scope = service::history(&mut tx, schema_id, &request.channel).await?;
    let problem = match before {
        None => Work::Receiving.standing(&mut tx, schema_id, &scope).await?,
        Some(_) => None,
    };
    let imported = match review {
        Some(_) => filter.imported(&mut tx, scope, before).await?,
        None => Vec::new(),
    };
    tx.rollback().await.map_err(crate::error::database)?;

    let waiting = match review {
        None => None,
        // The first page counts them all, the next ones only need their own.
        Some(review) => match waiting(
            db,
            reader,
            review,
            &imported,
            before.map(|_| limit as usize + 1),
        )
        .await
        {
            Ok(waiting) => Some(waiting),
            // The other views do not depend on the person's own tables.
            Err(error) if view != InboxView::ToImport && refused(&error) => None,
            Err(error) => return Err(error),
        },
    };

    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let mut ids = match &waiting {
        Some(waiting) if view == InboxView::ToImport => waiting
            .iter()
            .copied()
            .take(limit as usize + 1)
            .collect::<Vec<_>>(),
        _ => filter.page(&mut tx, scope, view, before, limit + 1).await?,
    };
    let counts = match before {
        None => Some(api::InboxCounts {
            to_import: waiting.map(|waiting| u32::try_from(waiting.len()).unwrap_or(u32::MAX)),
            ..filter.count(&mut tx, scope).await?
        }),
        Some(_) => None,
    };
    let more = ids.len() as i64 > limit;
    ids.truncate(limit as usize);
    let documents = storage::received_documents(&mut tx, &ids).await?;
    tx.rollback().await.map_err(crate::error::database)?;
    Ok(api::ListReceivedDocumentsResponse {
        next_before_id: if more {
            ids.last().copied().unwrap_or_default()
        } else {
            0
        },
        documents,
        problem,
        counts,
    })
}

/// Connect tables says no: no right, no such connection or the module is off.
fn refused(error: &Status) -> bool {
    matches!(
        error.code(),
        Code::PermissionDenied | Code::NotFound | Code::FailedPrecondition | Code::InvalidArgument
    )
}

/// The documents whose record still waits in at least one of the reviews, by
/// the rule and with the rights of Connect tables. `enough` ends the search early.
async fn waiting(
    db: &DatabaseContext,
    reader: &Reader<'_>,
    review: &api::ReviewScope,
    imported: &[Imported],
    enough: Option<usize>,
) -> Result<Vec<i64>, Status> {
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let mut open =
        connect_tables::Waiting::open(&mut tx, reader.role, &review.profile, &review.connections)
            .await?;
    let mut waiting = Vec::new();
    // Whoever needs only one page stops early. A count needs them all at once.
    let batch = enough.map_or(imported.len().max(1), |_| 500);
    for batch in imported.chunks(batch) {
        let records = batch.iter().map(Imported::record).collect::<Vec<_>>();
        let records = open.of(&records).await?;
        waiting.extend(
            batch
                .iter()
                .filter(|document| records.contains(&document.record()))
                .map(|document| document.id),
        );
        if enough.is_some_and(|enough| waiting.len() >= enough) {
            break;
        }
    }
    Ok(waiting)
}

/// Adds what is kept beside the inbox rows.
pub(super) async fn complete(
    connection: &mut PgConnection,
    documents: &mut [api::ReceivedDocument],
) -> Result<(), Status> {
    type Row = (
        i64,
        String,
        bool,
        Option<i32>,
        Option<jiff_sqlx::Date>,
        Option<jiff_sqlx::Date>,
        Option<Vec<String>>,
        Option<String>,
    );
    let ids = documents
        .iter()
        .map(|document| document.id)
        .collect::<Vec<_>>();
    let copies = received_files::States::load(&mut *connection, &ids).await?;
    let rows = sqlx::query_as::<_, Row>(
        "SELECT inbox.id, channel.protocol, channel.activated, details.kind,
                details.issue_date, details.due_date, details.ibans, details.supplier_name
         FROM e_inbox inbox JOIN einvoicing_channels channel ON channel.id = inbox.channel_id
         LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
         WHERE inbox.id = ANY($1)",
    )
    .bind(&ids)
    .fetch_all(connection)
    .await
    .map_err(crate::error::database)?;
    let text =
        |day: Option<jiff_sqlx::Date>| day.map(|day| day.to_jiff().to_string()).unwrap_or_default();
    for (id, protocol, activated, kind, issued, due, ibans, supplier) in rows {
        let Some(document) = documents.iter_mut().find(|document| document.id == id) else {
            continue;
        };
        document.kind = ReceivedKind::try_from(kind.unwrap_or_default())
            .map_err(crate::error::internal)?
            .into();
        document.issue_date = text(issued);
        document.due_date = text(due);
        document.ibans = ibans.unwrap_or_default();
        if let Some(supplier) = supplier.filter(|supplier| !supplier.is_empty()) {
            document.supplier_name = supplier;
        }
        if !document.not_fetched {
            document.copies = copies.of(id, Protocol::parse(&protocol)?, !activated);
        }
    }
    Ok(())
}
