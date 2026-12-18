//! Run the proposed owner edit through the ordinary writer, including pricing,
//! projection, script and posting rules, before offering it for confirmation.
use std::collections::BTreeMap;

use common::proto::kompress::tables_data::{
    OwnerMovePreview, OwnerMoveReview, PutTableDataRequest, PutTableDataResponse,
};
use prost::Message;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::computed_value::ComputedValues;
use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
use crate::auth::rbac::{self, action};
use crate::capabilities::RowOptions;
use crate::tables_data::row_locks::linked_row_id;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};

pub(crate) fn stale() -> Status {
    crate::i18n::status(Code::Aborted, "server-owner-move-stale")
}

pub(crate) async fn run(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    request: PutTableDataRequest,
    actor: Uuid,
    timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    affected: &[String],
    options: Option<RowOptions>,
    mut review: OwnerMoveReview,
    apply: bool,
) -> Result<(PutTableDataResponse, OwnerMovePreview), Status> {
    let confirmation = std::mem::take(&mut review.preview_token);
    if apply == confirmation.is_empty() || review.destination_id < 1 { return Err(stale()) }
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_one(&mut *tx).await.map_err(internal)?;
    let profile = request.profile_name.clone();
    let id = request.id;
    require_data_scope(&mut *tx, &profile).await?;
    let table = Table::for_review(&mut tx, &role, &profile, &request.table_name).await?;
    rbac::authorize_catalogue_on(&mut tx, &role, table.id, action::UPDATE).await?;
    let (parent, link) = crate::tables_data::row_locks::owner_link(&mut tx, table.id)
        .await?.ok_or_else(stale)?;
    rbac::authorize_catalogue_on(&mut tx, &role, parent, action::READ).await?;
    let before = table.read(&mut tx, id).await?;
    let copies = super::copied_fields::overrides(&mut tx, table.id, id).await?;
    let old = before.values.get(&link).and_then(linked_row_id).ok_or_else(stale)?;
    if old == review.destination_id { return Err(stale()) }
    let mut proof = serde_json::to_vec(&(
        "move", actor, &profile, table.id, table.revision, id, request.expected_revision,
        parent, old, review.destination_id, review.destination_revision,
        request.data.iter().collect::<BTreeMap<_, _>>(),
        review.expected_values.iter().collect::<BTreeMap<_, _>>(),
        options.as_ref().map(RowOptions::fingerprint), confirmed, affected,
    )).map_err(internal)?;
    let mut effects = Effects::new(&role, &profile);
    let response = Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, timezone, phone_country, confirmed, affected,
        options.clone(), Some(actor), ComputedValues::Supplied, Some(&mut tx),
        UpdatePurpose::Edit, Some(review), Some(&mut effects),
    )).await?;
    if let Some(options) = options {
        options.values().rows_written(&mut tx).await?;
    }
    let after = table.read(&mut tx, id).await?;
    let updated = super::copied_fields::overrides(&mut tx, table.id, id).await?;
    let mut preview = OwnerMovePreview {
        underlying_copies: super::copied_fields::underlying_changes(&table.columns, &copies, &updated),
        changes: table.changes(id, &before, &after, false).changes,
        ledgers: effects.changes,
        preview_token: String::new(),
    };
    let blocked = preview.ledgers.iter().any(|entry| !entry.blocked_columns.is_empty());
    if !blocked {
        crate::ledgers::numeric::require_final_balances(&mut tx).await?;
        // Equal balances can come from different ledger movements. Bind the
        // actual copied positions even if the visible totals are unchanged.
        let positions = super::link_positions::stored(&mut tx, table.id, id).await?;
        serde_json::to_writer(&mut proof, &positions).map_err(internal)?;
        preview.encode_length_delimited(&mut proof).map_err(internal)?;
        preview.preview_token = crate::digest::sha256_hex(&proof);
    }
    if !apply {
        tx.rollback().await.map_err(internal)?;
    } else {
        if blocked || preview.preview_token != confirmation { return Err(stale()) }
        tx.commit().await.map_err(crate::error::database)?;
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile, table_name: table.name, row_id: id,
        }));
    }
    Ok((response, preview))
}
