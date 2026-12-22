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

use super::computed_value::ComputedValues;
use super::ledger_correction::Table;
use super::ledger_review::Effects;
use super::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
use crate::auth::rbac::{self, action};
use crate::capabilities::RowOptions;
use crate::tables_data::row_locks::linked_row_id;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::catalog::shared::table_source;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::models::companion_role;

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
    pub(crate) display_name: String,
    linked_table_id: i64,
}

/// Both the editor and the writer use this list. Plain links with no dependent
/// values need no extra confirmation. New rows use the ordinary insert path.
pub(crate) async fn review_links(conn: &mut PgConnection, table: i64) -> Result<Vec<ReviewLink>, Status> {
    let priced = crate::modules::pricing::review_inputs(conn, table).await?;
    sqlx::query_as(
        "SELECT c.physical_name, c.display_name, l.linked_table_id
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
           )
         ORDER BY c.id",
    ).bind(table).bind(LinkMode::Copied as i16).bind(priced)
        .bind(common::company_registry::DIRECTORY_TABLE).fetch_all(conn).await.map_err(internal)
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
    review: Option<&OwnerMoveReview>,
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
    let mut found = false;
    if data.iter().any(|(name, value)| changed(name, value)) {
        for link in review_links(conn, table).await? {
            let Some(value) = data.get(&link.physical_name) else { continue };
            if !changed(&link.physical_name, value) { continue }
            let (Some(_), Some(effects)) = (review, effects.as_deref_mut()) else {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-link-review-required"));
            };
            found = true;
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
    if !found && review.is_some_and(|approval| approval.owner.is_none()) {
        return Err(stale());
    }
    Ok(())
}

pub(crate) async fn begin_review(pool: &PgPool) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, Status> {
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    Ok(tx)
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
    review: OwnerMoveReview,
    apply: bool,
) -> Result<(PutTableDataResponse, OwnerMovePreview), Status> {
    super::retry_transaction("owner move", || async {
        Box::pin(run_locked(
            begin_review(pool).await?, pool, indexer, request.clone(), actor, timezone, phone_country,
            confirmed, affected, options.clone(), ComputedValues::Supplied, review.clone(), apply,
        )).await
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
    confirmed: bool,
    affected: &[String],
    options: Option<RowOptions>,
    computed: ComputedValues,
    mut review: OwnerMoveReview,
    apply: bool,
) -> Result<(PutTableDataResponse, OwnerMovePreview), Status> {
    let confirmation = std::mem::take(&mut review.preview_token);
    if apply == confirmation.is_empty() { return Err(stale()) }
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(actor).fetch_one(&mut *tx).await.map_err(internal)?;
    let profile = request.profile_name.clone();
    let id = request.id;
    require_data_scope(&mut *tx, &profile).await?;
    let table = Table::for_review(&mut tx, &role, &profile, &request.table_name).await?;
    rbac::authorize_catalogue_on(&mut tx, &role, table.id, action::UPDATE).await?;
    let before = table.read(&mut tx, id).await?;
    let original_positions = super::link_positions::stored(&mut tx, table.id, id).await?;
    let owner = if let Some(destination) = &review.owner {
        let (parent, link) = crate::tables_data::row_locks::owner_link(&mut tx, table.id)
            .await?.ok_or_else(stale)?;
        rbac::authorize_catalogue_on(&mut tx, &role, parent, action::READ).await?;
        let old = before.values.get(&link).and_then(linked_row_id).ok_or_else(stale)?;
        if old == destination.id || destination.id < 1 || destination.revision < 1 { return Err(stale()) }
        Some((parent, old, destination.id, destination.revision))
    } else { None };
    let mut proof = serde_json::to_vec(&(
        match computed { ComputedValues::Supplied => "move", ComputedValues::Server => "computed-move" },
        actor, &profile, table.id, table.revision, id, request.expected_revision,
        owner,
        request.data.iter().collect::<BTreeMap<_, _>>(),
        review.expected_values.iter().collect::<BTreeMap<_, _>>(),
        options.as_ref().map(RowOptions::fingerprint), confirmed, affected,
    )).map_err(internal)?;
    let mut effects = Effects::new(&role, &profile);
    let mut response = Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, timezone, phone_country, confirmed, affected,
        options.clone(), Some(actor), computed, Some(&mut tx),
        UpdatePurpose::Edit, Some(review), Some(&mut effects),
    )).await?;
    if let Some(options) = options {
        options.values().rows_written(&mut tx).await?;
    }
    crate::modules::vat::settle(&mut tx, Some(actor)).await?;
    let after = table.read(&mut tx, id).await?;
    response.row_revision = after.revision;
    let positions = super::link_positions::stored(&mut tx, table.id, id).await?;
    let mut changes = table.changes(id, &before, &after, false).changes;
    // Bind the new conversion itself. Its provisional link would point to a rolled-back row.
    for column in &table.columns {
        if column.generated_role.as_deref() != Some(companion_role::CONVERSION) { continue }
        let name = &column.physical_name;
        let Some(new_id) = after.values[name].link_id() else { continue };
        let old_id = before.values[name].link_id();
        if old_id == Some(new_id) { continue }
        let evidence = crate::modules::exchange_rates::application::review_evidence(&mut tx, &profile, new_id).await?;
        serde_json::to_writer(&mut proof, &(column.id, old_id, evidence)).map_err(internal)?;
        changes.retain(|change| change.column != column.display_name);
    }
    let mut preview = OwnerMovePreview {
        refreshed_sources: super::copied_fields::refreshed_sources(
            &mut tx, table.id, &table.columns, &original_positions, &positions,
        ).await?,
        underlying_copies: super::copied_fields::underlying_changes(&table.columns, &before.copies, &after.copies),
        changes,
        ledgers: effects.changes,
        preview_token: String::new(),
    };
    let blocked = preview.ledgers.iter().any(|entry| !entry.blocked_columns.is_empty());
    if !blocked {
        crate::ledgers::numeric::require_final_balances(&mut tx).await?;
        // Equal balances can come from different ledger movements. Bind the
        // actual copied positions even if the visible totals are unchanged.
        serde_json::to_writer(&mut proof, &(&effects.references, positions)).map_err(internal)?;
        preview.encode_length_delimited(&mut proof).map_err(internal)?;
        preview.preview_token = crate::digest::sha256_hex(&proof);
    }
    if !apply {
        tx.rollback().await.map_err(internal)?;
    } else {
        if blocked || preview.preview_token != confirmation { return Err(stale()) }
        crate::modules::vat::commit(tx, Some(actor)).await?;
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile, table_name: table.name, row_id: id,
        }));
    }
    Ok((response, preview))
}
