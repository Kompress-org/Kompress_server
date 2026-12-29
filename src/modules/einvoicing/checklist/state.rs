//! How far every document of the list is. One query reads the state of all of
//! them from the links as they are now, so nothing is kept that could be wrong.

use std::collections::BTreeMap;

use common::proto::kompress::einvoicing::{
    self as api, ChecklistItemKind as Kind, InboxView, ProviderApproval,
};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row};
use tonic::Status;
use uuid::Uuid;

use super::super::answers;
use super::links::{self, Link};
use super::tables::{self, Received};

/// A row of the list, newest first.
#[derive(Clone, Copy, Debug, PartialEq, sqlx::FromRow)]
pub(in crate::modules::einvoicing) struct State {
    pub id: i64,
    decision: i32,
    problem: bool,
    done: i64,
    total: i64,
}

impl State {
    /// Every document is in exactly one view. A decision comes first, because
    /// a document that never got into the tables can be decided too.
    pub fn view(&self) -> InboxView {
        match ProviderApproval::try_from(self.decision) {
            Ok(ProviderApproval::Approved) => InboxView::Approved,
            Ok(ProviderApproval::Rejected) => InboxView::Rejected,
            _ if self.problem => InboxView::Problem,
            _ if self.done < self.total => InboxView::NotFinished,
            _ => InboxView::ToApprove,
        }
    }

    pub fn progress(&self) -> (u32, u32) {
        let count = |rows: i64| u32::try_from(rows).unwrap_or(u32::MAX);
        (count(self.done), count(self.total))
    }
}

/// Begins the statement of [`load`]. A SELECT of the wanted rows of the inbox
/// follows, with the columns `id`, `decision`, `problem`, `table_id` and `record_id`.
pub(in crate::modules::einvoicing) fn documents() -> QueryBuilder<Postgres> {
    QueryBuilder::new("WITH documents AS MATERIALIZED (")
}

/// `query` is [`documents`] with its SELECT. Without a year nothing is counted,
/// only the decisions and problems are told.
pub(in crate::modules::einvoicing) async fn load(
    connection: &mut PgConnection,
    schema: i64,
    year: &str,
    mut query: QueryBuilder<Postgres>,
) -> Result<Vec<State>, Status> {
    // The tables of the documents, looked up once and not for each of them.
    let tables = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT kept.table_id FROM xml_imports kept
         WHERE EXISTS (SELECT 1 FROM e_inbox inbox WHERE inbox.import_id = kept.id AND inbox.schema_id = $1)",
    )
    .bind(schema)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let received = tables::load(connection, &tables).await?;
    let columns = links::columns(connection, &received).await?;

    query.push("), alive (table_id, record_id) AS (SELECT NULL::BIGINT, NULL::BIGINT WHERE FALSE");
    let parts = received
        .iter()
        .flat_map(|received| {
            received
                .parts
                .iter()
                .map(move |part| (received.document, part))
        })
        .collect::<Vec<_>>();
    let whole = parts
        .iter()
        .filter(|(_, part)| part.kind == Kind::Document);
    for (document, part) in whole {
        query.push(format!(
            " UNION ALL SELECT {document}::BIGINT, rows.row_id FROM ({}) rows",
            part.rows_sql()
        ));
    }
    query.push("), items (id, table_id, row_id) AS (SELECT NULL::BIGINT, NULL::BIGINT, NULL::BIGINT WHERE FALSE");
    for (document, part) in parts {
        if !columns
            .iter()
            .any(|column| column.target == part.table && column.profile == year)
        {
            continue;
        }
        query.push(format!(
            " UNION ALL SELECT documents.id, {}::BIGINT, rows.row_id
              FROM documents JOIN ({}) rows ON rows.record_id = documents.record_id WHERE documents.table_id = {document}",
            part.table,
            part.rows_sql(),
        ));
    }
    // UNION keeps every row once, however many records link it.
    query.push(
        "), done (table_id, row_id) AS (
             SELECT table_id, row_id FROM einvoicing_not_needed
             UNION SELECT source_table_id, source_row_id FROM connect_tables_left_out",
    );
    for column in &columns {
        query.push(format!(
            " UNION SELECT links.table_id, links.row_id FROM ({}) links",
            column.links_sql()
        ));
    }
    query.push(
        "), counted AS (
             SELECT items.id, count(*) AS total, count(done.row_id) AS done
             FROM items LEFT JOIN done ON done.table_id = items.table_id AND done.row_id = items.row_id GROUP BY items.id
         )
         SELECT documents.id, documents.decision, documents.problem OR alive.record_id IS NULL AS problem,
                COALESCE(counted.done, 0) AS done, COALESCE(counted.total, 0) AS total
         FROM documents LEFT JOIN alive ON alive.table_id = documents.table_id AND alive.record_id = documents.record_id
         LEFT JOIN counted ON counted.id = documents.id ORDER BY documents.id DESC",
    );
    query
        .build_query_as()
        .fetch_all(connection)
        .await
        .map_err(crate::error::database)
}

/// Adds the decision that counts to these documents, and whether something
/// linked at the approval is no longer there. What is on them is counted by the
/// list and by the checklist, for the year a person looks at.
pub(in crate::modules::einvoicing) async fn complete(
    connection: &mut PgConnection,
    documents: &mut [api::ReceivedDocument],
) -> Result<(), Status> {
    let ids = documents
        .iter()
        .map(|document| document.id)
        .collect::<Vec<_>>();
    let rows = sqlx::query(
        "SELECT inbox.id, inbox.provider_approval, inbox.provider_updated_at, answers.journal,
                decided.entry, decided.links, decided.tell_at IS NOT NULL AS waiting, kept.table_id,
                CASE WHEN decided.tell_at IS NULL AND answers.journal ? 'kept' THEN decided.failure END AS refused
         FROM e_inbox inbox LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
         LEFT JOIN einvoicing_received_decisions decided ON decided.inbox_id = inbox.id
         LEFT JOIN xml_imports kept ON kept.id = inbox.import_id WHERE inbox.id = ANY($1)",
    )
    .bind(&ids)
    .fetch_all(&mut *connection)
    .await
    .map_err(crate::error::database)?;
    let mut linked = BTreeMap::<i64, Vec<Linked>>::new();
    let mut tables = Vec::new();
    for row in rows {
        let id = row.get::<i64, _>("id");
        let Some(document) = documents.iter_mut().find(|document| document.id == id) else {
            continue;
        };
        let (entry, mut decision) = answers::decision(&row)?.unzip();
        let ours = entry
            .flatten()
            .is_some_and(|entry| row.get::<Option<Uuid>, _>("entry") == Some(entry));
        if let Some(decision) = &mut decision {
            decision.postman_waiting = row.get("waiting");
            // Only we know the decision, and the postman will never take it.
            if ours {
                decision.postman_refused =
                    row.get::<Option<String>, _>("refused").unwrap_or_default();
            }
        }
        let approved = decision
            .as_ref()
            .is_some_and(|decision| decision.approval() == ProviderApproval::Approved);
        document.checklist = Some(api::ChecklistSummary {
            decision,
            ..Default::default()
        });
        if ours && approved {
            let links = row.get::<sqlx::types::Json<Vec<Linked>>, _>("links").0;
            if !links.is_empty() {
                linked.insert(id, links);
                tables.extend(row.get::<Option<i64>, _>("table_id"));
            }
        }
    }
    if linked.is_empty() {
        return Ok(());
    }
    tables.sort_unstable();
    tables.dedup();
    let received = tables::load(connection, &tables).await?;
    let present = present(connection, &received, linked.values().flatten()).await?;
    for (id, links) in linked {
        let changed = links.iter().any(|link| !present.contains(link));
        if let Some(summary) = documents
            .iter_mut()
            .find(|document| document.id == id)
            .and_then(|document| document.checklist.as_mut())
        {
            summary.changed_since_decision = changed;
        }
    }
    Ok(())
}

/// A link as it is kept with a decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub(super) struct Linked {
    column: i64,
    record: i64,
    row: i64,
}

impl From<&Link> for Linked {
    fn from(link: &Link) -> Self {
        Self {
            column: link.column_id,
            record: link.record_id,
            row: link.row_id,
        }
    }
}

/// Which of the kept links are still there.
async fn present<'a>(
    connection: &mut PgConnection,
    received: &[Received],
    kept: impl Iterator<Item = &'a Linked>,
) -> Result<Vec<Linked>, Status> {
    let columns = links::columns(connection, received).await?;
    let rows = kept
        .filter_map(|link| {
            let column = columns.iter().find(|column| column.id == link.column)?;
            Some((column.target, link.row))
        })
        .collect::<Vec<_>>();
    let links = links::of_rows(connection, &columns, &rows).await?;
    Ok(links.iter().map(Linked::from).collect())
}
