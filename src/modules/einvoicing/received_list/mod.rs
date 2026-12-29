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
use super::{checklist, received_files, service, storage};
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::db::DatabaseContext;
use filter::Filter;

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

/// A page of the list. The days of receipt are those of the time zone in the
/// person's own profile.
pub(super) async fn page(
    db: &DatabaseContext,
    timezone: &str,
    request: &api::ListReceivedDocumentsRequest,
) -> Result<api::ListReceivedDocumentsResponse, Status> {
    let filter = Filter::read(request, timezone)?;
    let view = InboxView::try_from(request.view)
        .map_err(|_| crate::i18n::status(Code::InvalidArgument, "server-inbox-view"))?;
    let year = request.year.trim();
    if year.is_empty() && matches!(view, InboxView::NotFinished | InboxView::ToApprove) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-inbox-year",
        ));
    }
    let limit = received_page_size(request.page_size) as usize;
    let before = (request.before_id > 0).then_some(request.before_id);

    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let schema_id = service::require_enabled(&mut tx, &request.profile_name).await?;
    let scope = service::history(&mut tx, schema_id, &request.channel).await?;
    if !year.is_empty() {
        require_data_scope(&mut *tx, year).await?;
    }
    let problem = match before {
        None => Work::Receiving.standing(&mut tx, schema_id, &scope).await?,
        Some(_) => None,
    };
    let mut query = checklist::state::documents();
    filter.select(&mut query, scope, before);
    let states = checklist::state::load(&mut tx, schema_id, year, query).await?;
    let shown = states
        .iter()
        .filter(|state| view == InboxView::Unspecified || state.view() == view)
        .take(limit + 1)
        .collect::<Vec<_>>();
    let more = shown.len() > limit;
    let ids = shown.iter().take(limit).map(|state| state.id).collect::<Vec<_>>();
    let mut documents = storage::received_documents(&mut tx, &ids).await?;
    tx.rollback().await.map_err(crate::error::database)?;
    for document in &mut documents {
        let state = shown.iter().find(|state| state.id == document.id);
        if let (Some(summary), Some(state)) = (&mut document.checklist, state) {
            (summary.done, summary.total) = state.progress();
        }
    }
    let count = |view: InboxView| {
        let documents = states.iter().filter(|state| state.view() == view).count();
        u32::try_from(documents).unwrap_or(u32::MAX)
    };
    let of_year = |view| (!year.is_empty()).then(|| count(view));
    Ok(api::ListReceivedDocumentsResponse {
        next_before_id: match ids.last() {
            Some(id) if more => *id,
            _ => 0,
        },
        documents,
        problem,
        counts: before.is_none().then(|| api::InboxCounts {
            all: u32::try_from(states.len()).unwrap_or(u32::MAX),
            not_finished: of_year(InboxView::NotFinished),
            to_approve: of_year(InboxView::ToApprove),
            approved: count(InboxView::Approved),
            rejected: count(InboxView::Rejected),
            problem: count(InboxView::Problem),
        }),
    })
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
    .fetch_all(&mut *connection)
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
    checklist::state::complete(connection, documents).await
}
