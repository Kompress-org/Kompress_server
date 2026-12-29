//! Approving and rejecting. The decision is saved here first and that is what
//! counts, for every document and with every postman.

use common::proto::kompress::einvoicing as api;
use sqlx::types::Json;
use tonic::{Code, Status};
use uuid::Uuid;

use super::super::answers::decide::{self, Decision};
use super::super::storage;
use super::items;
use super::state::Linked;
use super::telling;
use crate::db::DatabaseContext;

pub(in crate::modules::einvoicing) async fn decide(
    db: &DatabaseContext,
    actor: Uuid,
    request: &api::DecideReceivedInvoiceRequest,
) -> Result<(), Status> {
    let decision = Decision::read(request)?;
    let mut tx = db.begin().await.map_err(crate::error::database)?;
    let asked = super::asked(&mut tx, request.checklist.as_ref()).await?;
    // Two people decide one after the other, and the later decision counts.
    sqlx::query("SELECT id FROM e_inbox WHERE id = $1 FOR UPDATE")
        .bind(asked.inbox)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::database)?;
    let checked = items::read(&mut tx, asked.inbox, asked.year).await?;
    let open = checked.open().count();
    if decision.approves() && !request.with_open_items && open > 0 {
        return Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-checklist-open",
            &[("count", open.to_string())],
        ));
    }
    let saved = decide::save(&mut tx, asked.inbox, actor, decision).await?;
    if saved.new {
        // What waited for the postman or the supplier belonged to the old one.
        sqlx::query("DELETE FROM einvoicing_received_decisions WHERE inbox_id = $1")
            .bind(asked.inbox)
            .execute(&mut *tx)
            .await
            .map_err(crate::error::database)?;
    }
    // The same decision once more stands behind what is linked now, but whoever
    // only tells the supplier looks at no links. Only what the postman and the
    // supplier do not know yet is told, and what waits stays.
    let looked = saved.new || request.tell_supplier.is_none();
    let links = items::links(&mut tx, &checked).await?;
    let links = links.iter().map(Linked::from).collect::<Vec<_>>();
    sqlx::query(
        "INSERT INTO einvoicing_received_decisions AS known (inbox_id, entry, links, message, tell_at)
         VALUES ($1, $2, $3, $4, CASE WHEN $5 THEN CURRENT_TIMESTAMP END)
         ON CONFLICT (inbox_id) DO UPDATE
         SET entry = EXCLUDED.entry, links = CASE WHEN $6 THEN EXCLUDED.links ELSE known.links END,
             message = COALESCE(EXCLUDED.message, known.message),
             tell_at = COALESCE(EXCLUDED.tell_at, known.tell_at), failures = 0, failure = ''",
    )
    .bind(asked.inbox)
    .bind(saved.entry)
    .bind(Json(links))
    .bind(saved.message.map(Json))
    .bind(saved.tell)
    .bind(looked)
    .execute(&mut *tx)
    .await
    .map_err(crate::error::database)?;
    storage::announce_received(&mut tx, asked.schema).await?;
    tx.commit().await.map_err(crate::error::database)?;
    telling::wake();
    Ok(())
}
