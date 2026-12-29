//! iPoštár checks a supplier's bank account only after it has listed the
//! invoice. In its sandbox `iban_changed` and `new_supplier` came 6 to 22
//! seconds later. The invoice keeps its `updated_at`, so the cursor never
//! brings it again. Its warnings are asked for here, one document at a time,
//! without a trace at the postman and without touching the cursor.

use std::time::Duration;

use common::proto::kompress::common::{RecordWarning, UncheckedWarnings, record_warning};
use common::proto::kompress::einvoicing::PostmanProblemKind;
use futures::future::BoxFuture;
use jiff::{SignedDuration, Timestamp};
use jiff_sqlx::ToSqlx;
use sqlx::PgConnection;
use tonic::Status;

use super::super::super::storage::{self, Channel};
use super::super::super::{ID, provider_failed, received, service};
use super::super::problem::Problem;
use super::super::tracking::poll::Backoff;
use super::super::{Protocol, authenticate};
use super::background::Failures;
use crate::db::DatabaseContext;
use crate::modules::{legal_archive, xml};
use crate::tables_data::write_transaction;

/// How long after its arrival a document is asked about again. Three minutes
/// are many times what the postman needed and still come before anybody pays.
/// Four hours later is the same working day and covers a slow or broken check.
const LOOKS: [SignedDuration; 2] = [
    SignedDuration::from_secs(180),
    SignedDuration::from_hours(4),
];

/// When the postman could not tell the warnings of one document.
const AGAIN: SignedDuration = SignedDuration::from_hours(1);

/// How long an empty answer can still mean that the postman has not checked yet.
const CHECKING: SignedDuration = SignedDuration::from_secs(60);

/// One round of a connection. With a second between two documents it stays far
/// below the three requests a second the postman allows. The rest waits for
/// the next round.
const ROUND: i64 = 50;
const PAUSE: Duration = Duration::from_secs(1);

/// The longest a question of a person takes. Allow waits for it, approving does not.
const PATIENCE: Duration = Duration::from_secs(10);

/// After a week without an answer nobody asks any more, like about sent
/// invoices. An older one is asked about once more after a person did, as soon
/// as the postman can be reached within a week.
const DUE: &str = "warnings_due <= $1 AND settled_at IS NOT NULL AND GREATEST(settled_at, warnings_due) > $1 - INTERVAL '168 hours'";
const WEEK: SignedDuration = SignedDuration::from_hours(168);

fn next_look(settled: Timestamp, now: Timestamp) -> Option<Timestamp> {
    LOOKS
        .iter()
        .filter_map(|after| settled.checked_add(*after).ok())
        .find(|at| *at > now)
}

/// Plans the looks at a document that has just arrived. One that lay at the
/// postman for a day, as after a first connection, was listed with everything.
pub(super) async fn expect_more(
    connection: &mut PgConnection,
    channel: &Channel,
    id: i64,
    metadata: &serde_json::Value,
) -> Result<(), Status> {
    let now = Timestamp::now();
    let fresh = received::receipt_time(metadata)
        .is_none_or(|at| now.duration_since(at) < SignedDuration::from_hours(24));
    if channel.protocol.postman().capabilities().invoice_warnings && fresh {
        plan(connection, id, next_look(now, now)).await?;
    }
    Ok(())
}

async fn plan(
    connection: &mut PgConnection,
    id: i64,
    due: Option<Timestamp>,
) -> Result<(), Status> {
    sqlx::query("UPDATE e_inbox SET warnings_due = $2 WHERE id = $1")
        .bind(id)
        .bind(due.map(|at| at.to_sqlx()))
        .execute(connection)
        .await
        .map_err(crate::error::database)?;
    Ok(())
}

/// The looks that are due, also at invoices of a previous postman. They are
/// planned in the database, so a restart forgets none.
pub(in crate::modules::einvoicing) async fn collect(
    db: &DatabaseContext,
    failures: &mut Failures,
) -> sqlx::Result<()> {
    let step = db.setup_pause.step().await;
    let connections = sqlx::query_as::<_, (String, String, i64, jiff_sqlx::Timestamp)>(sqlx::AssertSqlSafe(format!(
        "SELECT s.name, c.name, c.id, c.updated_at
         FROM einvoicing_channels c JOIN schemas s ON s.id = c.schema_id
         WHERE NOT c.activated AND EXISTS (SELECT 1 FROM e_inbox WHERE channel_id = c.id AND {DUE})
           AND (SELECT count(*) FROM profile_modules WHERE scope_name = s.name AND module_id = ANY($2)) = $3
         ORDER BY c.id"
    )))
    .bind(Timestamp::now().to_sqlx())
    .bind([ID, xml::ID, legal_archive::ID])
    .bind(3_i64)
    .fetch_all(db.pool())
    .await?;
    drop(step);
    let mut previous = std::mem::take(&mut failures.0);
    for (profile, name, id, revision) in connections {
        let revision = revision.to_jiff();
        let last = previous
            .remove(&id)
            .filter(|last| last.revision == revision);
        if let Some(last) = last
            && last.waiting(Timestamp::now())
        {
            failures.0.insert(id, last);
            continue;
        }
        if let Err(error) = round(db, &profile, &name).await {
            tracing::warn!(id, code = ?error.code(), "Could not ask for the warnings of received invoices again");
            let until = Problem::in_status(&error).and_then(|problem| problem.until);
            failures.0.insert(
                id,
                Backoff::failed(last, revision, Timestamp::now()).no_sooner(until),
            );
        }
    }
    Ok(())
}

async fn round(db: &DatabaseContext, profile: &str, name: &str) -> Result<(), Status> {
    let step = db.setup_pause.step().await;
    let (schema, channel) = service::load_channel(db, profile, name).await?;
    drop(step);
    let (provider, _) = authenticate(db, profile, schema, &channel).await?;
    let step = db.setup_pause.step().await;
    let waiting =
        sqlx::query_as::<_, (i64, String, jiff_sqlx::Timestamp)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, provider_document_id, settled_at FROM e_inbox
             WHERE channel_id = $2 AND {DUE} ORDER BY warnings_due LIMIT $3"
        )))
        .bind(Timestamp::now().to_sqlx())
        .bind(channel.id)
        .bind(ROUND)
        .fetch_all(db.pool())
        .await
        .map_err(crate::error::database)?;
    drop(step);
    for (index, (id, remote, settled)) in waiting.into_iter().enumerate() {
        if index > 0 {
            tokio::time::sleep(PAUSE).await;
        }
        let told = match provider.invoice_warnings(&remote).await {
            Ok(told) => told,
            // Only this document. What is known of it stays, and the next look follows.
            Err(failure) if Problem::of(&failure).is_none() => None,
            Err(failure) => {
                // The account answered a moment ago, so perhaps only this document
                // fails. The next round starts with the others.
                if Problem::of(&failure).is_some_and(|problem| problem.kind == PostmanProblemKind::NoAnswer) {
                    save(db, channel.id, id, &remote, None, again(settled.to_jiff())).await?;
                }
                return Err(provider_failed(failure));
            }
        };
        if told.is_none() {
            tracing::warn!(
                id,
                "The postman did not tell the warnings of a received invoice"
            );
        }
        let due = match told {
            Some(_) => next_look(settled.to_jiff(), Timestamp::now()),
            None => again(settled.to_jiff()),
        };
        save(db, channel.id, id, &remote, told.as_deref(), due).await?;
    }
    Ok(())
}

fn again(settled: Timestamp) -> Option<Timestamp> {
    let now = Timestamp::now();
    (now.duration_since(settled) < WEEK)
        .then(|| now.checked_add(AGAIN).ok())
        .flatten()
}

async fn save(
    db: &DatabaseContext,
    channel: i64,
    id: i64,
    remote: &str,
    told: Option<&[digital_postman::InvoiceWarning]>,
    due: Option<Timestamp>,
) -> Result<(), Status> {
    write_transaction::retry(|| async {
        let _step = db.setup_pause.step().await;
        let mut tx = write_transaction::begin(db).await?;
        if let Some(told) = told {
            storage::add_warnings(&mut tx, channel, remote, told).await?;
        }
        plan(&mut tx, id, due).await?;
        write_transaction::commit(tx, None).await
    })
    .await
}

/// Where to ask about one received document.
#[derive(sqlx::FromRow)]
struct Receipt {
    id: i64,
    schema_id: i64,
    profile: String,
    channel: String,
    protocol: String,
    provider_document_id: String,
    metadata: serde_json::Value,
    settled_at: Option<jiff_sqlx::Timestamp>,
}

const RECEIPT: &str = "SELECT inbox.id, inbox.schema_id, s.name AS profile, c.name AS channel, c.protocol,
                              inbox.provider_document_id, inbox.metadata, inbox.settled_at
     FROM e_inbox inbox JOIN einvoicing_channels c ON c.id = inbox.channel_id JOIN schemas s ON s.id = inbox.schema_id";

impl Receipt {
    /// Other postmen never have a warning.
    fn warns(&self) -> Result<bool, Status> {
        let protocol = Protocol::parse(&self.protocol)?;
        Ok(protocol.postman().capabilities().invoice_warnings)
    }

    /// Saves what the postman tells now. False: it could not tell it in time.
    /// No connection to the database is held while it is asked.
    async fn recheck(&self, db: &DatabaseContext) -> Result<bool, Status> {
        if !self.warns()? {
            return Ok(true);
        }
        // Boxed, or the writers below are nested too deep for the review that waits here.
        let answer: BoxFuture<'_, Result<bool, Status>> = Box::pin(self.ask(db));
        let asked = tokio::time::timeout(PATIENCE, answer)
            .await
            .unwrap_or(Ok(false));
        if matches!(asked, Ok(true)) {
            return Ok(true);
        }
        let code = asked.err().map(|error| error.code());
        tracing::warn!(
            id = self.id,
            ?code,
            "Could not ask for the warnings of a received invoice for a person"
        );
        Ok(false)
    }

    /// False: the postman answered without telling the warnings, or has just got
    /// the invoice and may still find some.
    async fn ask(&self, db: &DatabaseContext) -> Result<bool, Status> {
        let (schema, channel) = service::load_channel(db, &self.profile, &self.channel).await?;
        let (provider, _) = authenticate(db, &self.profile, schema, &channel).await?;
        let Some(told) = provider
            .invoice_warnings(&self.provider_document_id)
            .await
            .map_err(provider_failed)?
        else {
            return Ok(false);
        };
        let checking = received::receipt_time(&self.metadata)
            .is_some_and(|at| Timestamp::now().duration_since(at) < CHECKING);
        if checking && told.is_empty() {
            return Ok(false);
        }
        let settled = self.settled_at.map(|at| at.to_jiff());
        let due = settled.and_then(|at| next_look(at, Timestamp::now()));
        let remote = &self.provider_document_id;
        save(db, channel.id, self.id, remote, Some(&told), due).await?;
        Ok(true)
    }
}

/// Nobody can say whether something is wrong with the account of the supplier.
pub(in crate::modules::einvoicing) fn unchecked() -> RecordWarning {
    RecordWarning {
        kind: Some(record_warning::Kind::UncheckedWarnings(UncheckedWarnings {})),
    }
}

/// Right before a person takes a received document into their own tables. A
/// postman that does not answer in time holds nobody up, but is reported.
pub(in crate::modules::einvoicing) async fn recheck(
    db: &DatabaseContext,
    role: &str,
    table: i64,
    record: i64,
) -> Result<Vec<RecordWarning>, Status> {
    let receipts = {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let receipts = sqlx::query_as::<_, Receipt>(sqlx::AssertSqlSafe(format!(
            "{RECEIPT} JOIN xml_imports kept ON kept.schema_id = inbox.schema_id AND kept.id = inbox.import_id
             WHERE kept.table_id = $1 AND kept.record_id = $2",
        )))
        .bind(table)
        .bind(record)
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::database)?;
        let Some(first) = receipts.first() else {
            return Ok(Vec::new());
        };
        if !received::inbox_readable(&mut connection, role, first.schema_id).await? {
            return Ok(Vec::new());
        }
        receipts
    };
    for receipt in receipts {
        if !receipt.recheck(db).await? {
            return Ok(vec![unchecked()]);
        }
    }
    Ok(Vec::new())
}

/// The same for one document of the inbox, before a person approves it. It
/// needs neither a record in the received tables nor a connection for it. When
/// no answer comes in time, the background asks again soon, also after a
/// restart. False: nobody could tell the warnings now.
pub(in crate::modules::einvoicing) async fn recheck_document(
    db: &DatabaseContext,
    id: i64,
) -> Result<bool, Status> {
    let receipt = sqlx::query_as::<_, Receipt>(sqlx::AssertSqlSafe(format!(
        "{RECEIPT} WHERE inbox.id = $1"
    )))
    .bind(id)
    .fetch_optional(db.pool())
    .await
    .map_err(crate::error::database)?;
    let Some(receipt) = receipt else {
        return Ok(true);
    };
    if receipt.warns()? {
        sqlx::query("UPDATE e_inbox SET warnings_due = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(id)
            .execute(db.pool())
            .await
            .map_err(crate::error::database)?;
    }
    receipt.recheck(db).await
}

#[test]
fn a_document_is_asked_about_twice_on_the_day_it_arrives() {
    let settled: Timestamp = "2026-12-28T08:00:00Z".parse().unwrap();
    let after = |minutes: i64| settled + SignedDuration::from_mins(minutes);
    assert_eq!(next_look(settled, settled), Some(after(3)));
    assert_eq!(next_look(settled, after(8)), Some(after(240)));
    // The server was off over both. One look is enough by then.
    assert_eq!(next_look(settled, after(241)), None);
}
