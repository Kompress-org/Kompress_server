//! What the list shows of a received document beside its inbox row.
//! Everything comes from our own database.

pub(super) mod details;

use common::proto::kompress::einvoicing::{self as api, ReceivedKind};
use sqlx::PgConnection;
use tonic::Status;

use super::protocol::Protocol;
use super::received_files;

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
    );
    let ids = documents
        .iter()
        .map(|document| document.id)
        .collect::<Vec<_>>();
    let copies = received_files::States::load(&mut *connection, &ids).await?;
    let rows = sqlx::query_as::<_, Row>(
        "SELECT inbox.id, channel.protocol, channel.activated, details.kind,
                details.issue_date, details.due_date, details.ibans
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
    for (id, protocol, activated, kind, issued, due, ibans) in rows {
        let Some(document) = documents.iter_mut().find(|document| document.id == id) else {
            continue;
        };
        document.kind = ReceivedKind::try_from(kind.unwrap_or_default())
            .map_err(crate::error::internal)?
            .into();
        document.issue_date = text(issued);
        document.due_date = text(due);
        document.ibans = ibans.unwrap_or_default();
        if !document.not_fetched {
            document.copies = copies.of(id, Protocol::parse(&protocol)?, !activated);
        }
    }
    Ok(())
}
