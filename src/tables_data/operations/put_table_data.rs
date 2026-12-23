// src/tables_data/operations/put_table_data.rs

use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::catalog::shared::table_source::TableSource;
use common::proto::kompress::tables_data::{OwnerMoveReview, PutTableDataRequest, PutTableDataResponse};
use sqlx::{PgPool, Postgres, Row, Transaction};

use super::post_table_data::TransactionScope;
use tonic::Status;
use uuid::Uuid;

use std::collections::{BTreeSet, HashMap};

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::system_table::reject_system_table_rows_by_name;
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use tokio::sync::mpsc;

use super::owner_move::stale as stale_move;
use super::row_stale_status;
use super::write_pipeline::{Evaluation, ExistingRow, WriteSchema, WriteTarget};

/// Updates table data with validation through associated scripts.
///
/// This function handles updating records in dynamically defined tables while:
/// - Validating permissions and column existence
/// - Executing validation scripts for computed columns
/// - Performing type-safe database updates
/// - Maintaining search index consistency
pub async fn put_table_data(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn put_table_data_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        &[],
        None,
        None,
        None,
    )
    .await
}

pub async fn put_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        &[],
        None,
        Some(actor_id),
        None,
    )
    .await
}

pub async fn put_table_data_confirmed_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        &expected_affected_profiles,
        None,
        None,
        None,
    )
    .await
}

pub async fn put_table_data_confirmed_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        &expected_affected_profiles,
        None,
        Some(actor_id),
        None,
    )
    .await
}

pub(crate) async fn put_table_data_with_confirmation_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PutTableDataResponse, Status> {
    Box::pin(put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country, confirmed,
        &expected_affected_profiles, capability_options, selected_by_user_id,
        None, UpdatePurpose::ModuleOrBatch, None, None,
    ))
    .await
}

/// Updates inside a `RowBatch` transaction. The batch sets the isolation
/// level, runs `rows_written` for the options, commits and notifies the indexer.
pub(super) async fn update_row_in_transaction(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    request: PutTableDataRequest,
    actor: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    affected_profiles: &[String],
    options: crate::capabilities::RowOptions,
) -> Result<PutTableDataResponse, Status> {
    Box::pin(put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country,
        confirmed, affected_profiles, Some(options), Some(actor),
        Some(transaction), UpdatePurpose::ModuleOrBatch, None, None,
    ))
    .await
}

/// A restore is a validated ordinary update with one extra guarantee. The
/// current generation is saved in this transaction even if nobody uses it.
pub(super) async fn restore_row_in_transaction(
    pool: &PgPool,
    tx: &mut Transaction<'_, Postgres>,
    request: PutTableDataRequest,
    actor: Uuid,
    indexer: &mpsc::Sender<IndexCommand>,
    phone_country: &str,
    from_version: i64,
    already_preserved: bool,
    copies: &super::copied_fields::Plan,
    owner_review: Option<(i64, i64)>,
) -> Result<PutTableDataResponse, Status> {
    Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, "UTC", Some(phone_country), false, &[], None,
        Some(actor), Some(tx),
        UpdatePurpose::Restore { version: from_version, already_preserved, copies, owner_review }, None, None,
    )).await
}

/// Runs once: a conflicting concurrent write fails closed as `Aborted`, and
/// the caller reloads the row and retries.
pub(crate) async fn put_table_data_attempt(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    review: Option<OwnerMoveReview>,
) -> Result<PutTableDataResponse, Status> {
    if let Some(review) = review {
        return super::owner_move::run(
            db_pool, indexer_tx, request, selected_by_user_id.ok_or_else(stale_move)?,
            user_timezone, phone_country, confirmed, expected_affected_profiles,
            capability_options, review, true,
        ).await.map(|(response, _)| response);
    }
    Box::pin(put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country,
        confirmed, expected_affected_profiles, capability_options,
        selected_by_user_id, None, UpdatePurpose::Edit, None, None,
    ))
    .await
}

async fn enforce_version_impact(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    record_id: i64,
    row_version: i64,
    changed: BTreeSet<String>,
    confirmed: bool,
    expected_affected_profiles: &[String],
) -> Result<(), Status> {
    if changed.is_empty() {
        return Ok(());
    }
    let impact = super::row_versioning::update_impact(
        tx,
        table_definition_id,
        record_id,
        row_version,
        Some(changed),
    )
    .await?;
    if impact.refused {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-a8f87ed39a56",
        ));
    }
    // A confirmation may name more profiles than this edit reaches, e.g.
    // when it came from the impact preview, which counts every column.
    let affected = impact.profiles.into_iter().collect::<Vec<_>>();
    if !affected.is_empty()
        && (!confirmed
            || !affected
                .iter()
                .all(|profile| expected_affected_profiles.contains(profile)))
    {
        return Err(super::versioned_update_confirmation_status(
            "server-detail-81237c035382",
            &[("v0", format!("{}", affected.join(", ")))],
            &affected,
        ));
    }
    Ok(())
}

struct EditHistory<'a> {
    owners: Option<crate::tables_data::row_locks::OwnerChain>,
    target: &'a ResolvedTable,
    source: &'a TableSource,
    record_id: i64,
    row_version: i64,
    shared: bool,
    restore_from: Option<i64>,
    already_preserved: bool,
    data_since: Option<jiff::Timestamp>,
    actor: Uuid,
    confirmed: bool,
    expected_affected_profiles: &'a [String],
}

impl EditHistory<'_> {
    /// Called with the live row locked. A snapshot advances the row revision
    /// before the edit, which any pending conversion must know.
    async fn before_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        changed: BTreeSet<String>,
    ) -> Result<Option<i64>, Status> {
        let table_id = self.target.table_definition_id;
        if self.source.history() == HistoryPolicy::CurrentOnly {
            enforce_version_impact(
                tx,
                table_id,
                self.record_id,
                self.row_version,
                changed,
                self.confirmed,
                self.expected_affected_profiles,
            )
            .await?;
            return Ok(None);
        }

        let mut revision = None;
        if super::row_versioning::needs_snapshot_before_change(
            tx, table_id, self.record_id, self.row_version, self.data_since, self.shared || self.restore_from.is_some(), changed,
        ).await? && !self.already_preserved {
            // A parent restored in this transaction may already have saved
            // this child. Keep the edit clock update above in both cases.
            let saved = super::row_versioning::save_before_edit(
                tx, self.target, self.source, self.record_id, self.actor, self.restore_from,
            ).await?;
            revision = Some(saved.row_revision);
        }
        // An owner snapshot may also advance this row. A conversion must
        // start at the revision after all of the pre-edit snapshots.
        if let Some(owners) = &self.owners
            && super::owned_history::before_change(tx, owners, self.actor).await?
        {
            revision = Some(sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT row_revision FROM {} WHERE id = $1 AND {}",
                self.source.physical_relation(), self.source.scope_predicate(),
            )))
            .bind(self.record_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?);
        }
        Ok(revision)
    }

    async fn before_settlement(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &mut crate::column_types::conversion::SettlementPlan<'_>,
        wrote_data: bool,
    ) -> Result<(), Status> {
        if plan.changed_columns().is_empty() {
            return Ok(());
        }
        let settled_columns = plan.changed_columns().iter().cloned().collect::<Vec<_>>();
        crate::tables_data::row_locks::guard_row_mutation(
            tx,
            self.target.schema_id,
            self.target.table_definition_id,
            self.record_id,
            &settled_columns,
            crate::tables_data::row_locks::RowMutationKind::Update,
        )
        .await?;
        // A managed row's earlier edit already accounted for the conversion.
        // Current-only storage still checks the exact impact before settlement.
        if (!wrote_data || self.source.history() == HistoryPolicy::CurrentOnly)
            && let Some(revision) = self.before_write(tx, plan.changed_columns().clone()).await?
        {
            plan.after_snapshot(revision);
        }
        Ok(())
    }
}

/// For an edit the server makes on its own. The caller already holds the
/// physical row lock. Read through the storage projection so current-only
/// module tables use their declared version.
pub(super) async fn before_server_edit(
    tx: &mut Transaction<'_, Postgres>,
    target: &ResolvedTable,
    source: &TableSource,
    record_id: i64,
    changed: BTreeSet<String>,
    actor: Uuid,
) -> Result<(), Status> {
    let (row_version, _revision, since): (i64, i64, Option<jiff_sqlx::Timestamp>) =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT live.version, live.row_revision, COALESCE(changes.changed_at, live.created_at)
             FROM {} live LEFT JOIN table_row_data_changes changes
               ON changes.table_definition_id = $1 AND changes.row_id = live.id
             WHERE live.id = $2",
            source.read_sql(),
        )))
        .bind(target.table_definition_id)
        .bind(record_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    #[cfg(feature = "custom_eshop")]
    let shared = crate::modules::eshop::shared_revision(tx, target.table_definition_id, record_id, _revision, row_version).await?;
    #[cfg(not(feature = "custom_eshop"))]
    let shared = false;
    EditHistory {
        owners: None, target, source, record_id, row_version, shared, restore_from: None, already_preserved: false,
        data_since: since.map(|value| value.to_jiff()), actor,
        confirmed: false, expected_affected_profiles: &[],
    }.before_write(tx, changed).await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum UpdatePurpose<'a> {
    Refresh(&'a super::copied_fields::Plan),
    Edit,
    ModuleOrBatch,
    Restore {
        owner_review: Option<(i64, i64)>,
        version: i64,
        already_preserved: bool,
        copies: &'a super::copied_fields::Plan,
    },
    CorrectLedgers([crate::ledgers::TouchedTarget; 2]),
}

pub(super) async fn put_table_data_attempt_with_transaction(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    external_transaction: Option<&mut Transaction<'_, Postgres>>,
    purpose: UpdatePurpose<'_>,
    review: Option<OwnerMoveReview>,
    mut effects_review: Option<&mut super::ledger_review::Effects>,
) -> Result<PutTableDataResponse, Status> {
    let restore_from = match purpose {
        UpdatePurpose::Restore { version, .. } => Some(version),
        _ => None,
    };
    let profile_name = request.profile_name;
    let table_name = request.table_name;
    let record_id = request.id;
    let expected_revision = request.expected_revision;
    if expected_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }

    let owns_transaction = external_transaction.is_none();
    let mut transaction = match external_transaction {
        Some(transaction) => TransactionScope::Borrowed(transaction),
        None => TransactionScope::Owned(db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to start data transaction: {}", error))
        })?),
    };
    let mut tx = transaction.as_mut();
    if owns_transaction {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate data transaction: {}", error))
            })?;
    }

    // Fetch schema and table metadata inside the transaction, after the table
    // definition is locked, so the row is checked against the definition it is
    // written under.
    crate::catalog::shared::table_resolution::require_data_scope(&mut **tx, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &profile_name,
        &table_name,
    )
    .await?;
    // Keep ledger postings stable for the entire row write.
    crate::catalog::repo::tables::lock_for_share(&mut **tx, resolved.table_definition_id)
        .await
        .map_err(crate::error::internal)?;
    let schema_id = resolved.schema_id;
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(&mut **tx, schema_id, &table_name).await?;

    let table_def = WriteSchema::load(tx, &resolved).await?;
    let mut parsed = table_def.parse_for(Some(record_id), super::value_overrides::write_cells(
        request.data, &table_def.names,
    )?)?;
    let mut accepted_link_versions =
        super::link_projections::extract_accepted_versions(&mut parsed.data, &table_def.columns)?;
    parsed.normalize(tx, false, phone_country).await?;
    let source = &table_def.source;
    let qualified_table = source.read_sql();
    let capability_values = capability_options.as_ref().map(|options| options.values());
    let capability_table = crate::capabilities::TableContext {
        schema_id,
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        table_name: &table_name,
        qualified_table: &qualified_table,
    };
    crate::capabilities::registry()
        .row_input(
            &mut **tx,
            &mut crate::capabilities::RowInput {
                reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                columns: &table_def.columns,
                names: &table_def.names,
                data: &mut parsed.data,
                options: capability_values,
            },
        )
        .await?;

    parsed.require_known_columns()?;
    let required_columns = table_def.read_columns();
    let (columns_clause, sources) = stored_row_select(
        &mut **tx,
        table_def.id,
        &required_columns,
        &table_def.logical_types,
        &table_def.mappings,
        "current_source.",
    )
    .await?;
    let select_sql = format!(
        "SELECT {columns_clause}, version AS __row_version,
                COALESCE((SELECT changed_at FROM table_row_data_changes
                          WHERE table_definition_id = $2 AND row_id = $1),
                         current_source.created_at) AS __data_since
         FROM {qualified_table} current_source WHERE id = $1 FOR UPDATE",
    );

    let current_row = sqlx::query(sqlx::AssertSqlSafe(select_sql))
        .bind(record_id)
        .bind(table_def.id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch current row state: {}", e)))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;

    let current_row_data =
        read_stored_row(&current_row, &required_columns, &table_def.logical_types, &table_def.mappings)?;
    // A full form save may echo the version shown for a suspended LOOKUP.
    // Its stored version can be older and still backs COPIED projections.
    // Do not treat that echo as acceptance of a new copy.
    if !accepted_link_versions.is_empty() && sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM table_row_lookup_suspensions
                       WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3)",
    )
    .bind(schema_id).bind(table_def.id).bind(record_id)
    .fetch_one(&mut **tx).await.map_err(crate::error::internal)? {
        for column in &table_def.columns {
            if column.link_mode == common::proto::kompress::table_definition::LinkMode::Lookup
                && accepted_link_versions.contains_key(&column.name)
                && parsed.data.get(&column.name).and_then(Cell::link_id)
                    == current_row_data.get(&column.name).and_then(Cell::link_id)
            {
                accepted_link_versions.remove(&column.name);
            }
        }
    }
    let capability_state = crate::capabilities::registry()
        .prepare_write(
            &mut tx,
            &mut crate::capabilities::RowInput {
                reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                columns: &table_def.columns,
                names: &table_def.names,
                data: &mut parsed.data,
                options: capability_values,
            },
        )
        .await?;
    crate::column_types::row_currency::settle_row_currencies(
        &mut *tx,
        table_def.id,
        &qualified_table,
        &table_def.mappings,
        &mut parsed.data,
        Some(record_id),
    )
    .await?;
    crate::modules::company_directory::check_company_sources(
        &mut tx, table_def.id, schema_id, &table_def.logical_types, &table_def.companions,
        &parsed.data, Some(&current_row_data),
    ).await?;

    // The restore planner has already excluded the fields the user chose
    // to keep. Replaying the entire snapshot would discard those choices.
    let terms = match purpose {
        UpdatePurpose::Refresh(plan) => Some(plan),
        UpdatePurpose::Restore { copies, .. } if !copies.changed.is_empty() => Some(copies),
        _ => None,
    };
    let current_revision = match current_row_data.get("row_revision") {
        Some(Cell::Integer(revision)) => *revision,
        _ => return Err(crate::error::internal("Stored row revision is invalid")),
    };
    if current_row_data.get("deleted") == Some(&Cell::Boolean(true)) {
        return Err(row_stale_status(
            "server-detail-fcc3736dc10b",
            &[("v0", format!("{}", record_id))],
        ));
    }
    if current_revision != expected_revision {
        return Err(row_stale_status(
            "server-detail-f1dcff514235",
            &[
                ("v0", format!("{}", record_id)),
                ("v1", format!("{}", expected_revision)),
                ("v2", format!("{}", current_revision)),
            ],
        ));
    }

    #[cfg(feature = "custom_eshop")]
    let shared = source.history() == HistoryPolicy::ManagedVersions
        && capability_state.iter().any(|state| matches!(state, crate::capabilities::ModuleWriteState::Eshop(..)))
        && crate::modules::eshop::shared_revision(
            &mut tx, table_def.id, record_id, current_revision,
            current_row.try_get("__row_version").map_err(crate::error::internal)?,
        ).await?;
    #[cfg(not(feature = "custom_eshop"))]
    let shared = false;
    let saved_conversions =
        crate::column_types::conversion::read_saved(&mut tx, &table_def.conversions, &sources, source, record_id).await?;

    // Explicit automatic choices on calculated links need the same review
    // as selected links, even though their destinations are computed later.
    let explicit_links = parsed.explicit_links();
    let target = WriteTarget::Update(ExistingRow {
        id: record_id, revision: current_revision, data: &current_row_data,
    });
    let resolved_row = parsed.resolve(tx, target, &accepted_link_versions, terms).await?;
    let evaluated = resolved_row.evaluate(tx, Evaluation::Save).await?;
    // Only the exchange can construct Received. Its binding is verified on
    // this transaction before commit, including for partial conflict imports.
    // The owner check below is independent and still applies to every writer.
    let shop_exchange = cfg!(feature = "custom_eshop")
        && capability_values.is_some_and(|options| options.eshop.is_some());
    if matches!(purpose, UpdatePurpose::Edit | UpdatePurpose::ModuleOrBatch)
        && !shop_exchange && !resolved.is_global && source.storage.is_none()
    {
        let links = PhysicalRow::from_storage(explicit_links.into_iter().filter_map(|name| {
            evaluated.changes().get(&name).cloned().map(|value| (name, value))
        }).collect());
        super::owner_move::guard_replacements(
            tx, table_def.id, record_id, table_def.lifecycle.owner_link_column.as_deref(), &current_row_data, &links,
            &accepted_link_versions, effects_review.as_deref_mut(),
        ).await?;
    }
    let (validated, owners) = evaluated.validate(
        tx, capability_table, selected_by_user_id, capability_values,
    ).await?;
    let data = validated.changes();
    let restored_owner = match purpose {
        UpdatePurpose::Restore { owner_review, .. } => owner_review,
        _ => None,
    };
    if restored_owner.is_some() && !validated.moves_owner() { return Err(stale_move()) }
    if validated.moves_owner() && !matches!(purpose, UpdatePurpose::CorrectLedgers(_)) {
        use crate::tables_data::row_locks::linked_row_id;
        let column = table_def.lifecycle.owner_link_column.as_ref().ok_or_else(stale_move)?;
        let old_id = current_row_data.get(column).and_then(linked_row_id).ok_or_else(stale_move)?;
        let new_id = data.get(column).and_then(linked_row_id).ok_or_else(stale_move)?;
        let parent = owners.as_ref().and_then(|chain| chain.levels.first()).ok_or_else(stale_move)?;
        let destination = parent.rows.iter().find(|row| row.id == new_id).ok_or_else(stale_move)?;
        if let Some(expected) = restored_owner {
            if expected != (new_id, destination.revision) { return Err(stale_move()) }
        } else {
            let effects = effects_review.as_deref_mut().filter(|_| review.is_some())
                .ok_or_else(super::owner_move::required)?;
            crate::auth::rbac::authorize_catalogue_read_on(tx, &effects.role, parent.table_id).await?;
            effects.required = true;
            effects.references.push((parent.table_id, new_id, destination.revision));
            effects.owner = Some(common::proto::kompress::tables_data::OwnerMove {
                table_name: parent.source.relation.clone(), old_id, new_id,
            });
        }
    }
    let document = matches!(purpose, UpdatePurpose::Edit).then(|| {
        super::live_results::document(table_def.id, record_id, owners.as_ref())
    });
    let history = EditHistory {
        owners,
        shared,
        restore_from,
        already_preserved: matches!(purpose, UpdatePurpose::Restore { already_preserved: true, .. }),
        target: &resolved,
        source,
        record_id,
        row_version: current_row.try_get("__row_version").map_err(crate::error::internal)?,
        data_since: current_row
            .try_get::<Option<jiff_sqlx::Timestamp>, _>("__data_since")
            .map_err(crate::error::internal)?
            .map(|timestamp| timestamp.to_jiff()),
        actor: selected_by_user_id.unwrap_or_else(Uuid::nil),
        confirmed,
        expected_affected_profiles,
    };

    let reviewed = review.is_some() || restored_owner.is_some();
    let reviewed_link_ids = (reviewed && !accepted_link_versions.is_empty()).then(|| {
        accepted_link_versions.keys().filter_map(|column| {
            let id = data.get(column)?.link_id()?;
            Some((column.as_str(), id))
        }).collect::<HashMap<_, _>>()
    });

    let bound = validated.bind(user_timezone, None)?;
    // Compare the values the UPDATE will store. This includes the actual link
    // pins, stored overrides and normalized temporal values, even on a full save.
    let mut changed = bound.differences(tx).await?;
    // Advancing a company version changes the protected reference even
    // when the directory id and all visible values stay the same.
    for name in accepted_link_versions.keys() {
        if table_def.logical_types.get(name).is_some_and(crate::modules::company_directory::is_company_link)
            && changed.contains(&crate::table_definition::managed_table::link_version_column_name(name))
            && !changed.contains(name)
        {
            changed.push(name.clone());
        }
    }
    if let Some(link_ids) = reviewed_link_ids {
        super::link_positions::include_refreshed_links(
            tx, table_def.id, record_id, &current_row_data, &link_ids, &mut changed,
        ).await?;
    }
    if let Some(plan) = terms {
        // A new pin can have the same displayed price or remain hidden by
        // a manual override. It still changes the row's historical evidence.
        changed.extend(plan.changed.iter().cloned());
        changed.sort();
        changed.dedup();
    }
    crate::tables_data::row_locks::guard_row_mutation(
        &mut tx,
        schema_id,
        table_def.id,
        record_id,
        &changed,
        crate::tables_data::row_locks::RowMutationKind::Update,
    )
    .await?;

    if bound.is_empty() && capability_options.is_none() && terms.is_none() {
        let has_waiting_conversion = saved_conversions
            .iter()
            .any(crate::column_types::conversion::SavedConversion::is_waiting);
        if has_waiting_conversion {
            let save_context = crate::column_types::conversion::SaveContext {
                profile_name: &profile_name,
                table_definition_id: table_def.id,
                source,
                names: &table_def.names,
                record_id,
                actor: selected_by_user_id,
            };
            let mut plan = crate::column_types::conversion::plan_settlement(
                &mut tx,
                &table_def.conversions,
                &sources,
                &save_context,
                Some(&saved_conversions),
            )
            .await?;
            if !plan.is_empty() {
                history.before_settlement(&mut tx, &mut plan, false).await?;
                let settled = plan.changed_columns().clone();
                crate::column_types::conversion::apply_settlement(&mut tx, plan, &save_context)
                    .await?;
                super::live_results::follow_edit(
                    tx,
                    vec![super::live_results::Change::updated(table_def.id, record_id, settled, &current_row_data)],
                    &BTreeSet::new(),
                    selected_by_user_id,
                    super::live_results::Review { document, effects: effects_review, rate_changes: None },
                )
                .await?;
                let revision_sql = format!(
                    "SELECT row_revision FROM {} current_source WHERE id = $1",
                    qualified_table
                );
                let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
                    .bind(record_id)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!(
                            "Failed to read updated row revision: {error}"
                        ))
                    })?;
                let value_overrides =
                    super::value_overrides::warnings(&mut **tx, table_def.id, record_id).await?;
                if row_revision != current_revision {
                    enqueue_search_index_job(
                        &mut tx,
                        &profile_name,
                        &table_name,
                        record_id,
                        SearchIndexOperation::Upsert,
                    )
                    .await
                    .map_err(|error| {
                        crate::error::internal(format!(
                            "Failed to persist search indexing job: {error}"
                        ))
                    })?;
                }
                if let TransactionScope::Owned(tx) = transaction {
                    tx.commit().await.map_err(crate::error::database_with("Transaction commit failed"))?;
                    if row_revision != current_revision {
                        notify_indexer(
                            indexer_tx,
                            IndexCommand::AddOrUpdate(IndexCommandData {
                                profile_name: profile_name.clone(),
                                table_name: table_name.clone(),
                                row_id: record_id,
                            }),
                        );
                    }
                }
                return Ok(PutTableDataResponse {
                    success: true,
                    message: crate::i18n::text("server-final-e5b951565823").into(),
                    updated_id: record_id,
                    row_revision,
                    module_records: Vec::new(),
                    value_overrides,
                });
            }
        }
        return Ok(PutTableDataResponse {
            success: true,
            message: crate::i18n::text("server-final-e5b951565823").into(),
            updated_id: record_id,
            row_revision: current_revision,
            module_records: Vec::new(),
            value_overrides: super::value_overrides::warnings(
                &mut **tx,
                table_def.id,
                record_id,
            )
            .await?,
        });
    }

    let wrote_data = !changed.is_empty();
    let mut affected = changed.iter().cloned().collect::<BTreeSet<_>>();
    if wrote_data {
        affected.extend(accepted_link_versions.keys().cloned());
        affected.extend(bound.projection_names().cloned());
        // A conversion may settle after the UPDATE. Account for all its
        // possible outputs while the pre-edit row can still be saved.
        let outputs = crate::column_types::conversion::outputs_reached(
            &table_def.conversions,
            &saved_conversions,
            &affected,
            source.history() == HistoryPolicy::ManagedVersions,
        );
        affected.extend(outputs);
        history.before_write(&mut tx, affected.clone()).await?;
    }

    let stored = bound.persist(tx, &capability_state).await?;
    let updated_id = stored.id;
    if stored.writes_links() && wrote_data {
        super::link_positions::after_write(tx, table_def.id, source, updated_id, Some(&changed)).await?;
    }
    if let Some(plan) = terms {
        plan.save(tx, table_def.id, updated_id).await?;
    }

    #[cfg(feature = "custom_eshop")]
    let stock = crate::modules::eshop::StockTarget::lock(&mut tx, capability_values).await?;
    if let Some(effects) = effects_review.as_deref_mut() {
        effects.capture(tx, &resolved, updated_id, stored.effective()).await?;
    }
    let touched_ledger_targets = stored.reconcile(tx, &profile_name).await?;
    // A correction must show every affected ledger. Do not silently include
    // a third target reached through a script or another posting.
    if let UpdatePurpose::CorrectLedgers(allowed) = purpose
        && touched_ledger_targets.iter().any(|target| !allowed.contains(target))
    {
        return Err(super::ledger_correction::unsupported());
    }
    // A restore must never replay or reverse historical ledger effects,
    // including contributions produced indirectly by recalculated scripts.
    if restore_from.is_some() && !touched_ledger_targets.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition, "server-row-restore-ledger",
        ));
    }
    crate::ledgers::refresh::recompute_targets(&mut tx, &profile_name, &touched_ledger_targets)
        .await?;
    #[cfg(feature = "custom_eshop")]
    if let Some(stock) = stock {
        stock.finish(&mut tx, &touched_ledger_targets).await?;
    }
    stored.save_temporal_inputs(tx).await?;

    let save_context = crate::column_types::conversion::SaveContext {
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        source,
        names: &table_def.names,
        record_id: updated_id,
        actor: selected_by_user_id,
    };
    let mut settlement_plan = crate::column_types::conversion::plan_settlement(
        &mut tx,
        &table_def.conversions,
        &sources,
        &save_context,
        Some(&saved_conversions),
    )
    .await?;
    #[cfg(feature = "custom_eshop")]
    if shared && !wrote_data && settlement_plan.changed_columns().is_empty() {
        crate::modules::eshop::unchanged(
            &mut tx, schema_id, table_def.id, record_id, current_revision, stored.revision,
        ).await?;
    }
    history.before_settlement(&mut tx, &mut settlement_plan, wrote_data).await?;
    affected.extend(settlement_plan.changed_columns().iter().cloned());
    crate::column_types::conversion::apply_settlement(&mut tx, settlement_plan, &save_context)
        .await?;

    let row_revision = stored.revision(tx).await?;
    let mut capability_output = crate::capabilities::registry()
        .row(
            &mut tx,
            crate::capabilities::RowPhase::AfterWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                record_id: Some(updated_id),
                revision: row_revision,
                actor_id: selected_by_user_id,
                previous: Some(&current_row_data),
                changes: Some(stored.changes()),
                options: capability_values,
            },
        )
        .await?;
    let amounts = crate::modules::accounting::posting::sync_after_parent_update(
        &mut tx,
        table_def.id,
        updated_id,
        &current_row_data,
        stored.changes(),
        &mut capability_output,
    )
    .await?;
    let rate_changed = document.is_some() && table_def.rate.as_ref().is_some_and(|columns| {
        current_row_data.get(&columns.rate).is_some_and(|old| !old.is_empty()
            && stored.changes().get(&columns.rate).is_some_and(|new| !old.same_value(new)))
    });
    // A nested LOOKUP or a ledger can change independently of the owner's
    // revision. Validate the copied results before committing any side effects.
    if let Some(review) = &review && !review.expected_values.is_empty() {
        let visibility = crate::capabilities::for_table_on(tx, table_def.id).await?
            .column_visibility(&table_name, &table_def.mappings)?;
        let row = super::row_history::live_fields(
            tx, &resolved, source, updated_id, &table_def.mappings, &visibility,
        ).await?.ok_or_else(stale_move)?;
        let aliases = crate::catalog::shared::option_aliases::load_output_aliases(&mut **tx, table_def.id).await?;
        for (alias, expected) in &review.expected_values {
            let physical = table_def.names.physical(alias)?;
            let field = row.fields.iter().find(|field| field.physical == physical).ok_or_else(stale_move)?;
            let actual = field.public_cell(&aliases, &field.name);
            if actual != Cell::from_request(expected.clone(), alias)? {
                return Err(stale_move());
            }
        }
    }
    super::live_results::follow_edit(
        tx,
        vec![super::live_results::Change::updated(table_def.id, updated_id, affected, &current_row_data)],
        &touched_ledger_targets,
        selected_by_user_id,
        super::live_results::Review { document, effects: effects_review, rate_changes: rate_changed.then_some(amounts) },
    )
    .await?;
    let committed = stored.finish(tx, &profile_name).await?;
    if let TransactionScope::Owned(mut tx) = transaction {
        if let Some(options) = &capability_options {
            options.values().rows_written(&mut tx).await?;
        }
        tx.commit().await.map_err(crate::error::database_with("Failed to commit data transaction"))?;
    }
    // Queue record for search index update
    let command = IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        row_id: updated_id,
    });

    if owns_transaction {
        notify_indexer(indexer_tx, command);
    }

    let mut response = PutTableDataResponse {
        success: true,
        message: crate::i18n::text("server-final-70fe20558a8f").into(),
        updated_id: committed.id,
        row_revision: committed.revision,
        module_records: Vec::new(),
        value_overrides: committed.value_overrides,
    };
    crate::capabilities::registry().decorate_response(
        &capability_output,
        &mut crate::capabilities::RowResponse::Update(&mut response),
    );
    Ok(response)
}
