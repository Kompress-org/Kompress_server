//! What a person looks for, as conditions on the inbox.

use common::proto::kompress::einvoicing as api;
use jiff::{Timestamp, civil::Date};
use jiff_sqlx::ToSqlx;
use sqlx::{Postgres, QueryBuilder};
use tonic::{Code, Status};

use super::super::answers::decided_sql;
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

    /// The documents as `checklist::state::load` reads them, in any order.
    pub fn select(&self, query: &mut QueryBuilder<Postgres>, scope: History, before: Option<i64>) {
        query.push(format!(
            "SELECT inbox.id, {} AS decision, kept.table_id, kept.record_id,
                    NOT inbox.fetched OR inbox.settled_at IS NULL OR inbox.import_error <> '' AS problem
             FROM e_inbox inbox
             LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
             LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
             LEFT JOIN xml_imports kept ON kept.id = inbox.import_id
             WHERE inbox.",
            decided_sql(),
        ));
        scope.filter(query);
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
        if let Some(id) = before {
            query.push(" AND inbox.id < ").push_bind(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds(from: &str, to: &str, timezone: &str) -> (String, String) {
        let request = api::ListReceivedDocumentsRequest {
            received_from: from.into(),
            received_to: to.into(),
            ..Default::default()
        };
        let filter = Filter::read(&request, timezone).unwrap();
        (filter.from.unwrap().to_string(), filter.until.unwrap().to_string())
    }

    #[test]
    fn a_day_runs_from_its_first_instant_to_the_first_of_the_next() {
        for (day, timezone, from, until) in [
            // The day of a clock change has 23 hours.
            ("2026-03-29", "Europe/Bratislava", "2026-03-28T23:00:00Z", "2026-03-29T22:00:00Z"),
            // Midnight was skipped, the day began at 01:00.
            ("2024-03-10", "America/Havana", "2024-03-10T05:00:00Z", "2024-03-11T04:00:00Z"),
            // 23:30 was followed by 00:30, which is when the day began.
            ("1919-03-31", "America/Toronto", "1919-03-31T04:30:00Z", "1919-04-01T04:00:00Z"),
        ] {
            assert_eq!(bounds(day, day, timezone), (from.into(), until.into()), "{day} {timezone}");
        }
    }
}
