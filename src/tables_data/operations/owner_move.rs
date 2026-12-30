//! Run the proposed reference or owner edit through the ordinary writer, including pricing,
//! projection, script and posting rules, before offering it for confirmation.
use std::collections::{BTreeMap, HashMap};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    OwnerMovePreview, OwnerMoveReview, PutTableDataRequest, PutTableDataResponse,
};
use prost::Message;
use sqlx::{PgConnection, PgPool};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
use crate::auth::rbac::{self, action};
use crate::capabilities::RowOptions;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::catalog::shared::table_source;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::write_transaction;

pub(super) fn required() -> Status {
    let mut status = crate::i18n::status(Code::FailedPrecondition, "server-review-required");
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::REVIEW_REQUIRED_REASON),
    );
    status
}

pub(crate) fn stale() -> Status {
    let mut status = crate::i18n::status(Code::Aborted, "server-owner-move-stale");
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_STALE_REASON),
    );
    status
}

#[derive(sqlx::FromRow)]
pub(crate) struct ReviewLink {
    pub(crate) physical_name: String,
    linked_table_id: i64,
}

pub(crate) async fn review_links(conn: &mut PgConnection, table: i64) -> Result<Vec<ReviewLink>, Status> {
    review_selections(conn, table, &[]).await
}

/// A plain LOOKUP needs no review on a normal edit. An explicit acceptance
/// must bind the revision and values being made its new baseline.
async fn review_selections(
    conn: &mut PgConnection,
    table: i64,
    accepted: &[String],
) -> Result<Vec<ReviewLink>, Status> {
    let priced = crate::modules::pricing::review_inputs(conn, table).await?;
    sqlx::query_as(
        "SELECT c.physical_name, l.linked_table_id
         FROM table_definition_links l
         JOIN table_definition_columns c ON c.id = l.column_id
         JOIN table_definitions t ON t.id = l.source_table_id AND NOT t.deleted
         JOIN table_definitions target ON target.id = l.linked_table_id
         WHERE t.id = $1 AND t.table_kind = 'dynamic'
           AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.output_column_id = c.id)
           AND (
               (target.canonical_table_name <> $4 AND (l.mode = $2
                   OR EXISTS (SELECT 1 FROM table_definition_link_projections p WHERE p.link_column_id = c.id)))
               OR EXISTS (SELECT 1 FROM table_definition_ledger_postings posting WHERE posting.link_column_id = c.id)
               OR EXISTS (SELECT 1 FROM script_dependencies dep WHERE dep.link_column_id = c.id)
               OR c.id = ANY($3)
               OR (l.mode = $6 AND c.physical_name = ANY($5))
           )
         ORDER BY c.id",
    ).bind(table).bind(LinkMode::Copied as i16).bind(priced)
        .bind(common::company_registry::DIRECTORY_TABLE).bind(accepted).bind(LinkMode::Lookup as i16)
        .fetch_all(conn).await.map_err(internal)
}

/// Use resolved physical input, excluding links that were only recalculated.
/// An explicit removal or selection must receive the same review as a swap.
pub(super) async fn guard_replacements(
    conn: &mut PgConnection,
    table: i64,
    owner: Option<&str>,
    before: &PhysicalRow<Cell>,
    data: &PhysicalRow<Cell>,
    accepted: &HashMap<String, i64>,
    mut effects: Option<&mut Effects>,
) -> Result<(), Status> {
    let changed = |name: &str, value: &Cell| {
        if before.get(name).and_then(Cell::link_id) == value.link_id() {
            // A bare id on a form save leaves existing copies alone. Explicit
            // acceptance replaces them, even on an unchanged owner link.
            accepted.contains_key(name)
        } else {
            Some(name) != owner
        }
    };
    if data.iter().any(|(name, value)| changed(name, value)) {
        let selections = accepted.keys().cloned().collect::<Vec<_>>();
        for link in review_selections(conn, table, &selections).await? {
            let Some(value) = data.get(&link.physical_name) else { continue };
            if !changed(&link.physical_name, value) { continue }
            let effects = effects.as_deref_mut().ok_or_else(required)?;
            effects.required = true;
            let target = link.linked_table_id;
            rbac::authorize_catalogue_on(conn, &effects.role, target, action::READ).await?;
            let Some(id) = value.link_id() else { continue };
            let source = table_source::load(&mut *conn, target).await?;
            // A live target can change in place without advancing its business
            // version. Bind the exact destination revision before posting.
            let revision: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision FROM {} linked WHERE linked.id = $1 AND NOT linked.deleted",
                source.read_sql(),
            ))).bind(id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
            effects.references.push((target, id, revision));
        }
    }
    Ok(())
}

pub(crate) async fn begin_review(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, Status> {
    write_transaction::begin(pool).await
}

pub(crate) async fn run(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    request: PutTableDataRequest,
    actor: Uuid,
    timezone: &str,
    phone_country: Option<&str>,
    options: Option<RowOptions>,
    review: OwnerMoveReview,
    apply: bool,
) -> Result<(PutTableDataResponse, OwnerMovePreview), Status> {
    write_transaction::retry(|| async {
        run_locked(
            begin_review(pool).await?, pool, indexer, request.clone(), actor, timezone, phone_country,
            options.clone(), review.clone(), apply,
        ).await
    }).await
}

/// A caller with additional preconditions can lock and verify them in the same
/// transaction that computes the effects and verifies the confirmation.
pub(crate) async fn run_locked(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    request: PutTableDataRequest,
    actor: Uuid,
    timezone: &str,
    phone_country: Option<&str>,
    options: Option<RowOptions>,
    review: OwnerMoveReview,
    apply: bool,
) -> Result<(PutTableDataResponse, OwnerMovePreview), Status> {
    let profile = request.profile_name.clone();
    let id = request.id;
    let (response, preview, name) = reviewed_update(
        &mut tx, pool, indexer, request, actor, timezone, phone_country, options, review, apply, UpdatePurpose::Edit,
    ).await?;
    if !apply {
        tx.rollback().await.map_err(internal)?;
    } else {
        write_transaction::commit_rows(tx, Some(actor), &profile).await?;
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile, table_name: name, row_id: id,
        }));
    }
    Ok((response, preview))
}

pub(crate) async fn reviewed_update(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    request: PutTableDataRequest,
    actor: Uuid,
    timezone: &str,
    phone_country: Option<&str>,
    options: Option<RowOptions>,
    mut review: OwnerMoveReview,
    apply: bool,
    purpose: UpdatePurpose<'_>,
) -> Result<(PutTableDataResponse, OwnerMovePreview, String), Status> {
    let confirmation = std::mem::take(&mut review.preview_token);
    if apply == confirmation.is_empty() { return Err(stale()) }
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_one(&mut **tx).await.map_err(internal)?;
    let profile = request.profile_name.clone();
    let id = request.id;
    require_data_scope(&mut **tx, &profile).await?;
    let table = Table::for_edit(tx, &role, &profile, &request.table_name).await?;
    rbac::authorize_catalogue_on(tx, &role, table.id, action::UPDATE).await?;
    let before = table.read(tx, id).await?;
    let original_positions = super::link_positions::stored(tx, table.id, id).await?;
    let mut proof = serde_json::to_vec(&(
        "move",
        actor, &profile, table.id, table.revision, id, request.expected_revision,
        request.data.iter().collect::<BTreeMap<_, _>>(),
        review.expected_values.iter().collect::<BTreeMap<_, _>>(),
        options.as_ref().map(RowOptions::fingerprint),
    )).map_err(internal)?;
    let mut effects = Effects::new(&role, Some((table.id, id)));
    let transaction = match purpose {
        UpdatePurpose::Protected(pass) => super::row_batch::TransactionScope::Recalculating(tx, pass.clone()),
        _ => super::row_batch::TransactionScope::Borrowed(tx),
    };
    let response = Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, timezone, phone_country,
        options, Some(actor), Some(transaction),
        purpose, Some(review), Some(&mut effects),
    )).await?;
    if !effects.required && !matches!(purpose, UpdatePurpose::Protected(_)) { return Err(stale()) }
    let after = table.read(tx, id).await?;
    let mut positions = super::link_positions::stored(tx, table.id, id).await?;
    proof.extend_from_slice(&effects.conversion_proof);
    let mut changes = table.changes(tx, id, &before, &after, false, &mut proof).await?.changes;
    changes.extend(effects.labels.remove(&(table.id, id)).unwrap_or_default());
    let mut preview = OwnerMovePreview {
        refreshed_sources: super::copied_fields::refreshed_sources(
            tx, table.id, &table.columns, &original_positions, &positions,
        ).await?,
        underlying_copies: super::copied_fields::underlying_changes(&table.columns, &before.copies, &after.copies),
        changes,
        owner: effects.owner,
        records: effects.changes,
        hidden_records: effects.hidden_records,
        preview_token: String::new(),
    };
    // The preview rolls back. Its acceptance timestamp necessarily differs
    // from the real save, but values, revisions and ledger movements must match.
    for position in positions.values_mut() {
        position.captured_at = None;
    }
    serde_json::to_writer(&mut proof, &(&effects.references, positions)).map_err(internal)?;
    sign(tx, &mut preview, proof, apply, &confirmation).await?;
    Ok((response, preview, table.name))
}

async fn sign(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    preview: &mut OwnerMovePreview,
    mut proof: Vec<u8>,
    apply: bool,
    confirmation: &str,
) -> Result<(), Status> {
    let blocked = preview.records.iter().any(|entry| !entry.blocked_columns.is_empty());
    if !blocked {
        crate::ledgers::numeric::require_final_balances(tx).await?;
        preview.encode_length_delimited(&mut proof).map_err(internal)?;
        preview.preview_token = crate::digest::sha256_hex(&proof);
    }
    if apply && (blocked || preview.preview_token != confirmation) { return Err(stale()) }
    Ok(())
}

pub(crate) async fn review_unlock(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    released: crate::tables_data::row_locks::TreeRows,
    actor: Option<Uuid>,
    operation: impl serde::Serialize,
    apply: bool,
    confirmation: &str,
) -> Result<OwnerMovePreview, Status> {
    let mut effects = if apply && confirmation.is_empty() {
        None
    } else {
        let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
            .bind(actor).fetch_one(&mut **tx).await.map_err(internal)?;
        let mut effects = Effects::new(&role, None);
        effects.unlocking = true;
        Some(effects)
    };
    let mut review = super::live_results::Review { effects: effects.as_mut(), ..Default::default() };
    super::live_results::unlock(tx, released, actor, &mut review).await?;
    if !review.required {
        return if apply && confirmation.is_empty() { Ok(Default::default()) } else { Err(stale()) };
    }
    let mut effects = effects.ok_or_else(required)?;
    effects.finish(tx).await?;
    let mut proof = serde_json::to_vec(&("unlock", actor, operation, &effects.references)).map_err(internal)?;
    proof.extend_from_slice(&effects.conversion_proof);
    let mut preview = OwnerMovePreview {
        records: effects.changes, hidden_records: effects.hidden_records, ..Default::default()
    };
    sign(tx, &mut preview, proof, apply, confirmation).await?;
    Ok(preview)
}
