//! Run the proposed reference or owner edit through the ordinary writer, including pricing,
//! projection, script and posting rules, before offering it for confirmation.
use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::table_definition::LinkMode;
use common::proto::kompress::tables_data::{
    RecordChangePreview, RecordChangeReview, PutTableDataRequest, PutTableDataResponse,
};
use prost::Message;
use sqlx::{PgConnection, PgPool};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::ledger_correction::{Snapshot, Table};
use super::ledger_review::Effects;
use super::put_table_data::{UpdatePurpose, put_table_data_attempt_with_transaction};
use crate::auth::rbac::{self, action};
use crate::capabilities::RowOptions;
use crate::tables_data::row_locks::linked_row_id;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::table_resolution::require_data_scope;
use crate::catalog::shared::table_source;
use crate::column_types::conversion::{ConversionColumn, RateReview};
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
    // Accepting a directory version can settle a waiting conversion, even
    // when no calculation reads the changed company fields.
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
               OR (target.canonical_table_name = $4 AND l.mode = $2 AND EXISTS (
                   SELECT 1 FROM table_definition_rates rate
                   JOIN table_definition_columns selection ON selection.id = rate.rate_column_id
                   WHERE selection.table_definition_id = t.id
               ))
               OR EXISTS (SELECT 1 FROM table_definition_ledger_postings posting WHERE posting.link_column_id = c.id)
               OR EXISTS (SELECT 1 FROM script_dependencies dep WHERE dep.link_column_id = c.id)
               OR c.id = ANY($3)
           )
         ORDER BY c.id",
    ).bind(table).bind(LinkMode::Copied as i16).bind(priced)
        .bind(common::company_registry::DIRECTORY_TABLE).fetch_all(conn).await.map_err(internal)
}

pub(super) async fn rate_review(
    conn: &mut PgConnection,
    table: i64,
    names: &ColumnNames,
    conversions: &[ConversionColumn],
    before: &PhysicalRow<Cell>,
    data: &mut PhysicalRow<Cell>,
    accepted: &mut HashMap<String, i64>,
    review: &RecordChangeReview,
    effects: &mut Effects,
) -> Result<RateReview<'static>, Status> {
    let mut rates = RateReview { inherited: review.owner.is_some(), ..Default::default() };
    if review.refresh_rate_columns.is_empty() { return Ok(rates) }
    effects.authorize_rates()?;
    let links = review_links(conn, table).await?;
    for alias in &review.refresh_rate_columns {
        let selection = names.physical(alias)?;
        let conversion = conversions.iter()
            .find(|column| column.accepted == selection)
            .and_then(|column| column.selectors.as_ref())
            .ok_or_else(|| crate::i18n::status_args(
                Code::InvalidArgument, "server-template-9d4241e07afd", &[("v0", alias.clone())],
            ))?;
        if !rates.refresh.insert(selection.to_owned()) {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument, "server-template-400afd157ef5", &[("v0", alias.clone())],
            ));
        }
        effects.refresh.insert((table, selection.to_owned()));
        // A refresh of a saved rate accepts the current COPIED generation,
        // even when a partial edit omitted the unchanged link.
        let rate = &conversion.rate;
        if accepted.contains_key(rate) { continue }
        let Some(id) = data.get(rate).or_else(|| before.get(rate)).and_then(Cell::link_id) else { continue };
        let target = links.iter().find(|link| &link.physical_name == rate).ok_or_else(stale)?.linked_table_id;
        rbac::authorize_catalogue_read_on(conn, &effects.role, target).await?;
        let source = table_source::load(&mut *conn, target).await?;
        let version = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT version FROM {} linked WHERE linked.id = $1 AND NOT linked.deleted FOR SHARE",
            source.read_sql(),
        ))).bind(id).fetch_optional(&mut *conn).await.map_err(internal)?.ok_or_else(stale)?;
        if !data.contains_key(rate) { rates.implicit_pins.insert(rate.clone()); }
        data.insert(rate.clone(), Cell::Link { id, version: None });
        accepted.insert(rate.clone(), version);
    }
    Ok(rates)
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
    review: Option<&RecordChangeReview>,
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
        for link in review_links(conn, table).await? {
            let Some(value) = data.get(&link.physical_name) else { continue };
            if !changed(&link.physical_name, value) { continue }
            let (Some(_), Some(effects)) = (review, effects.as_deref_mut()) else {
                return Err(crate::i18n::status(Code::FailedPrecondition, "server-link-review-required"));
            };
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
    review: RecordChangeReview,
    apply: bool,
) -> Result<(PutTableDataResponse, RecordChangePreview), Status> {
    run_locked(
        begin_review(pool).await?, pool, indexer, request, actor, timezone, phone_country,
        confirmed, affected, options, review, apply,
    ).await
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
    mut review: RecordChangeReview,
    apply: bool,
) -> Result<(PutTableDataResponse, RecordChangePreview), Status> {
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
    let proof = serde_json::to_vec(&(
        "record-change",
        actor, &profile, table.id, table.revision, id, request.expected_revision,
        owner, &review.refresh_rate_columns,
        request.data.iter().collect::<BTreeMap<_, _>>(),
        review.expected_values.iter().collect::<BTreeMap<_, _>>(),
        options.as_ref().map(RowOptions::fingerprint), confirmed, affected,
    )).map_err(internal)?;
    let expected = std::mem::take(&mut review.expected_values);
    let mut effects = Effects::new(&role, &profile);
    let response = Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, timezone, phone_country, confirmed, affected,
        options.clone(), Some(actor), Some(&mut tx),
        UpdatePurpose::Edit, Some(review), Some(&mut effects), None,
    )).await?;
    if let Some(options) = options {
        options.values().rows_written(&mut tx).await?;
    }
    let after = table.read(&mut tx, id).await?;
    // Validate the effective results even for a refresh without row inputs.
    if !expected.is_empty() {
        let names = ColumnNames::from_mappings(&table.columns)?;
        let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut *tx, table.id).await?;
        for (physical, value) in PhysicalRow::from_public(expected, &names, &[])?.into_inner() {
            if table.columns.iter().any(|column| column.physical_name == physical
                && (column.generated_role.as_deref() == Some(companion_role::CONVERSION)
                    || column.field_type.is_exchange_rate()))
            {
                return Err(stale());
            }
            let alias = names.alias(&physical)?;
            let actual = match after.values.get(&physical).ok_or_else(stale)? {
                Cell::Text(text) => Cell::Text(aliases.get(alias).and_then(|values| values.get(text)).unwrap_or(text).clone()),
                cell => cell.clone(),
            };
            if actual != Cell::from_request(value, alias)? { return Err(stale()) }
        }
    }
    let preview = finish_review(
        tx, indexer, profile, table, id, before, after, original_positions,
        effects, response.affected_records.clone(), proof, confirmation,
    ).await?;
    Ok((response, preview))
}

/// A selective copy refresh can change a rate on an owned row. Bind and
/// display the same effects as a direct edit before allowing either to commit.
pub(super) async fn finish_review(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    indexer: &mpsc::Sender<IndexCommand>,
    profile: String,
    table: Table,
    id: i64,
    before: Snapshot,
    after: Snapshot,
    original_positions: super::link_positions::Positions,
    mut effects: Effects,
    affected_records: Vec<common::proto::kompress::tables_data::AffectedRecord>,
    mut proof: Vec<u8>,
    confirmation: String,
) -> Result<RecordChangePreview, Status> {
    let positions = super::link_positions::stored(&mut tx, table.id, id).await?;
    let mut changes = table.changes(id, &before, &after, false).changes;
    effects.capture_conversions(&mut tx, &table, id, &before, &after).await?;
    // The preview carries the evidence itself. A provisional link would point to a rolled-back row.
    for column in &table.columns {
        if column.generated_role.as_deref() != Some(companion_role::CONVERSION)
            && !column.field_type.is_exchange_rate() { continue }
        changes.retain(|change| change.column != column.display_name);
    }
    let mut changed = effects.changed_rates;
    for row in &affected_records {
        for change in &row.changes {
            changed.entry((row.table_name.clone(), change.column.clone())).or_default().insert(row.id);
        }
    }
    for change in &changes {
        changed.entry((table.name.clone(), change.column.clone())).or_default().insert(id);
    }
    let mut preview = RecordChangePreview {
        dependencies: crate::table_script::flow::changed_inputs(&mut tx, table.source.schema_id, &changed, &effects.related).await?,
        refreshed_sources: super::copied_fields::refreshed_sources(
            &mut tx, table.id, &table.columns, &original_positions, &positions,
        ).await?,
        underlying_copies: super::copied_fields::underlying_changes(&table.columns, &before.copies, &after.copies),
        changes,
        ledgers: effects.changes,
        conversions: effects.conversions,
        preview_token: String::new(),
        affected_records,
        unlisted_records: effects.unlisted_records,
    };
    preview.dependencies.retain(|edge| {
        effects.generated_dates.get(&(edge.table_name.clone(), edge.id, edge.column.clone())) != Some(&edge.input_column)
    });
    let blocked = preview.ledgers.iter().any(|entry| !entry.blocked_columns.is_empty());
    if !blocked {
        crate::ledgers::numeric::require_final_balances(&mut tx).await?;
        // Equal balances can come from different ledger movements. Bind the
        // actual copied positions even if the visible totals are unchanged.
        serde_json::to_writer(&mut proof, &(&effects.references, positions)).map_err(internal)?;
        proof.extend_from_slice(&effects.conversion_proof);
        // Protobuf maps do not define an iteration order. Bind each field
        // state to its row in sorted order before encoding the other fields.
        let mut canonical = preview.clone();
        for row in &mut canonical.affected_records {
            let states = std::mem::take(&mut row.field_states).into_iter().collect::<BTreeMap<_, _>>();
            serde_json::to_writer(&mut proof, &(&row.table_name, row.id, states)).map_err(internal)?;
        }
        canonical.encode_length_delimited(&mut proof).map_err(internal)?;
        preview.preview_token = crate::digest::sha256_hex(&proof);
    }
    if confirmation.is_empty() {
        tx.rollback().await.map_err(internal)?;
    } else {
        if blocked || preview.preview_token != confirmation { return Err(stale()) }
        tx.commit().await.map_err(crate::error::database)?;
        let mut updated = BTreeSet::from([(table.name, id)]);
        updated.extend(preview.affected_records.iter().map(|record| (record.table_name.clone(), record.id)));
        updated.extend(preview.ledgers.iter().map(|record| (record.table_name.clone(), record.id)));
        updated.extend(preview.conversions.iter().map(|change| (change.table_name.clone(), change.id)));
        for (table_name, row_id) in updated {
            notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: profile.clone(), table_name, row_id,
            }));
        }
    }
    Ok(preview)
}
