//! What a person looks for, as conditions on the inbox.

use common::proto::kompress::einvoicing::{self as api, InboxView, ProviderApproval};
use jiff::{Timestamp, civil::Date};
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, Postgres, QueryBuilder};
use tonic::{Code, Status};

use super::super::answers::{DECISION, rejected_sql};
use super::super::storage::History;

/// Search text of a document whose details are still to be filled.
const SEARCHED: &str = "COALESCE(details.search_text, received_search_fold(
    concat_ws(E'\\n', inbox.supplier_name, inbox.invoice_number, inbox.metadata->>'senderParticipantId')))";
const RECEIVED: &str = "COALESCE(details.received_at, inbox.received_at)";

pub(super) struct Filter {
    text: Option<String>,
    from: Option<Timestamp>,
    until: Option<Timestamp>,
}

/// A document with the record the received tables made of it.
#[derive(sqlx::FromRow)]
pub(super) struct Imported {
    pub id: i64,
    table_id: i64,
    record_id: i64,
}

impl Imported {
    pub fn record(&self) -> (i64, i64) {
        (self.table_id, self.record_id)
    }
}

fn invalid_dates() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-inbox-dates")
}

fn day(value: &str) -> Result<Option<Date>, Status> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    value.parse().map(Some).map_err(|_| invalid_dates())
}

/// The documents a view holds.
fn condition(view: InboxView) -> String {
    match view {
        InboxView::Unspecified | InboxView::ToImport => "TRUE".into(),
        InboxView::ToApprove => format!(
            "(inbox.fetched AND inbox.settled_at IS NOT NULL AND {DECISION} = {} AND NOT {})",
            ProviderApproval::Pending as i32,
            rejected_sql(),
        ),
        InboxView::Rejected => rejected_sql(),
        InboxView::Problem => {
            "(NOT inbox.fetched OR inbox.settled_at IS NULL OR inbox.import_error <> '')".into()
        }
    }
}

impl Filter {
    /// Dates are whole days of the time zone, both included.
    pub fn read(
        request: &api::ListReceivedDocumentsRequest,
        timezone: &str,
    ) -> Result<Self, Status> {
        let text = request.text.trim();
        if text.contains('\0') {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-inbox-text",
            ));
        }
        let start = |day: Date| {
            day.in_tz(timezone)
                .map(|day| day.timestamp())
                .map_err(|_| invalid_dates())
        };
        let (first, last) = (day(&request.received_from)?, day(&request.received_to)?);
        if first.zip(last).is_some_and(|(first, last)| first > last) {
            return Err(invalid_dates());
        }
        let after = last
            .map(|last| last.tomorrow().map_err(|_| invalid_dates()))
            .transpose()?;
        Ok(Self {
            text: (!text.is_empty()).then(|| text.to_owned()),
            from: first.map(start).transpose()?,
            until: after.map(start).transpose()?,
        })
    }

    fn select(&self, columns: &str, scope: History) -> QueryBuilder<Postgres> {
        let mut query = QueryBuilder::<Postgres>::new(format!(
            "SELECT {columns} FROM e_inbox inbox
             LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
             LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
             LEFT JOIN xml_imports kept ON kept.id = inbox.import_id
             WHERE inbox."
        ));
        scope.filter(&mut query);
        if let Some(text) = &self.text {
            query
                .push(format!(" AND strpos({SEARCHED}, received_search_fold("))
                .push_bind(text.clone())
                .push(")) > 0");
        }
        if let Some(from) = self.from {
            query
                .push(format!(" AND {RECEIVED} >= "))
                .push_bind(from.to_sqlx());
        }
        if let Some(until) = self.until {
            query
                .push(format!(" AND {RECEIVED} < "))
                .push_bind(until.to_sqlx());
        }
        query
    }

    /// The newest documents of a view, older than `before`.
    pub async fn page(
        &self,
        connection: &mut PgConnection,
        scope: History,
        view: InboxView,
        before: Option<i64>,
        limit: i64,
    ) -> Result<Vec<i64>, Status> {
        let mut query = self.select("inbox.id", scope);
        query.push(format!(" AND {}", condition(view)));
        if let Some(id) = before {
            query.push(" AND inbox.id < ").push_bind(id);
        }
        query
            .push(" ORDER BY inbox.id DESC LIMIT ")
            .push_bind(limit);
        query
            .build_query_scalar()
            .fetch_all(connection)
            .await
            .map_err(crate::error::database)
    }

    /// What can wait in a review, newest first. Rejected documents are left out.
    pub async fn imported(
        &self,
        connection: &mut PgConnection,
        scope: History,
        before: Option<i64>,
    ) -> Result<Vec<Imported>, Status> {
        let mut query = self.select("inbox.id, kept.table_id, kept.record_id", scope);
        query.push(format!(
            " AND kept.record_id IS NOT NULL AND NOT {}",
            rejected_sql()
        ));
        if let Some(id) = before {
            query.push(" AND inbox.id < ").push_bind(id);
        }
        query.push(" ORDER BY inbox.id DESC");
        query
            .build_query_as()
            .fetch_all(connection)
            .await
            .map_err(crate::error::database)
    }

    pub async fn count(
        &self,
        connection: &mut PgConnection,
        scope: History,
    ) -> Result<api::InboxCounts, Status> {
        let columns = [
            InboxView::Unspecified,
            InboxView::ToApprove,
            InboxView::Rejected,
            InboxView::Problem,
        ]
        .map(|view| format!("count(*) FILTER (WHERE {})", condition(view)))
        .join(", ");
        let (all, to_approve, rejected, problem) = self
            .select(&columns, scope)
            .build_query_as::<(i64, i64, i64, i64)>()
            .fetch_one(connection)
            .await
            .map_err(crate::error::database)?;
        let count = |documents: i64| u32::try_from(documents).unwrap_or(u32::MAX);
        Ok(api::InboxCounts {
            all: count(all),
            to_approve: count(to_approve),
            rejected: count(rejected),
            problem: count(problem),
            to_import: None,
        })
    }
}
