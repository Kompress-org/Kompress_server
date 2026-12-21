use common::field_type::{FieldType, RateMode};
// src/tables_data/operations/put_table_data.rs

use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::catalog::shared::table_source::{TableSource, quote};
use common::blueprint::ScriptEnforcement;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::tables_data::{OwnerMoveReview, PutTableDataRequest, PutTableDataResponse};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction};

use super::post_table_data::TransactionScope;
use tonic::Status;
use uuid::Uuid;

use std::collections::{BTreeSet, HashMap, HashSet};

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{
    CompanionColumns, dangling_link_status, duplicate_value_status, load_table_column_mappings,
};
use crate::catalog::shared::system_table::{
    reject_system_table_rows_by_name, validate_user_maintained_system_table_write,
};
use crate::column_types::conversion::{ConversionColumn, RateReview, SavedConversion};
use crate::column_types::credit_card::validate_credit_card_values;
use crate::column_types::email_address::validate_email_address_values;
use crate::column_types::gtin::validate_gtin_values;
use crate::column_types::iban::enrich_iban_values;
use crate::column_types::money::validate_money_input;
use crate::column_types::phone_number::enrich_phone_values;
use crate::column_types::storage::Storage;
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use crate::steel::execution;
use crate::table_definition::models::{companion_role, is_ledger_backed};
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};
use tokio::sync::mpsc;
use tracing::error;

use super::cell_binding::{BoundColumn, bind_cell};
use super::computed_value::{ComparedValueSource, ComputedValues, request_value, values_match};
use super::owner_move::stale as stale_move;
use super::script_overrides::OverrideWrite;
use super::{computed_value_mismatch_status, row_stale_status};

struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
    enforcement: ScriptEnforcement,
}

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
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        Vec::new(),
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
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        Vec::new(),
        None,
        Some(actor_id),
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
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        expected_affected_profiles,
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
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        expected_affected_profiles,
        None,
        Some(actor_id),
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
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        confirmed,
        &expected_affected_profiles,
        capability_options,
        selected_by_user_id,
        ComputedValues::Supplied,
        None,
    )
    .await
}

/// An update by a server-side writer. Script-computed columns it leaves out
/// are stored as the scripts compute them; see [`ComputedValues`].
pub(crate) async fn put_table_data_server_computed(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    options: Option<crate::capabilities::RowOptions>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt(
        db_pool,
        request,
        indexer_tx,
        "UTC",
        None,
        confirmed,
        &expected_affected_profiles,
        options,
        Some(actor_id),
        ComputedValues::Server,
        None,
    )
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
    computed: ComputedValues,
    options: crate::capabilities::RowOptions,
) -> Result<PutTableDataResponse, Status> {
    Box::pin(put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country,
        confirmed, affected_profiles, Some(options), Some(actor),
        computed, Some(transaction), UpdatePurpose::Edit, None, None,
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
    owner_review: Option<OwnerMoveReview>,
    snapshot: &serde_json::Value,
) -> Result<PutTableDataResponse, Status> {
    Box::pin(put_table_data_attempt_with_transaction(
        pool, request, indexer, "UTC", Some(phone_country), false, &[], None,
        Some(actor), ComputedValues::Server, Some(tx),
        UpdatePurpose::Restore { version: from_version, already_preserved, copies, snapshot }, owner_review, None,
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
    computed: ComputedValues,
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
        selected_by_user_id, computed, None, UpdatePurpose::Edit, None, None,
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
    conversions: &'a [ConversionColumn],
    saved_conversions: &'a [SavedConversion],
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
        // Even a recent proof belongs to the old version. A group's first
        // quote can also settle owned rows, so preserve the entire tree first.
        let mut preserve = self.shared || self.restore_from.is_some();
        let mut groups = Vec::new();
        for (column, saved) in self.conversions.iter().zip(self.saved_conversions) {
            let proof = column.member.as_ref().is_some_and(|member| changed.contains(&member.link));
            if !changed.contains(&column.accepted) && !proof { continue }
            if saved.accepted.is_some() {
                preserve = true;
                break;
            }
            if !groups.contains(&column.accepted) {
                groups.push(column.accepted.clone());
            }
        }
        if !preserve && !groups.is_empty() {
            preserve = super::rate_cascade::has_inheriting_children(tx, table_id, self.record_id, &groups).await?;
        }
        if super::row_versioning::needs_snapshot_before_change(
            tx, table_id, self.record_id, self.row_version, self.data_since, preserve, changed,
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

/// The caller already holds the physical row lock. Read through the storage
/// projection so current-only module tables use their declared version.
pub(super) async fn before_module_restore(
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
        conversions: &[], saved_conversions: &[],
        data_since: since.map(|value| value.to_jiff()), actor,
        confirmed: false, expected_affected_profiles: &[],
    }.before_write(tx, changed).await?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum UpdatePurpose<'a> {
    Refresh(&'a super::copied_fields::Plan),
    Edit,
    Restore {
        version: i64,
        already_preserved: bool,
        copies: &'a super::copied_fields::Plan,
        snapshot: &'a serde_json::Value,
    },
    CorrectLedgers([crate::ledgers::TouchedTarget; 2]),
}

pub(super) async fn put_table_data_attempt_with_transaction(
    db_pool: &PgPool,
    mut request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    computed: ComputedValues,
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
    let storage_schema_name = resolved.schema_name.clone();
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(&mut **tx, schema_id, &table_name).await?;

    struct TableDefinitionRow {
        id: i64,
        columns: serde_json::Value,
    }
    let table_def = sqlx::query_as!(
        TableDefinitionRow,
        "SELECT id, columns FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let lifecycle =
        crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, table_def.id)
            .await?;

    let stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(&mut **tx, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    let value_bindings = crate::capabilities::registry()
        .value_bindings(&mut **tx, table_def.id)
        .await?;
    let mut column_names =
        crate::catalog::shared::row_data::ColumnNames::from_mappings(&column_mappings)?;
    value_bindings.add_input_names(&mut column_names)?;
    let (mut data, mut write_modes) = super::script_overrides::write_cells(
        std::mem::take(&mut request.data), &column_names,
    )?;
    validate_user_maintained_system_table_write(
        &table_name,
        data.keys().map(String::as_str),
        false,
    )?;
    let stored_columns = crate::catalog::shared::row_data::physical_column_definitions(
        &stored_columns,
        &column_mappings,
    )?;
    let stored_columns = stored_columns.into_iter()
        .map(crate::table_definition::models::ColumnDeclaration::from_request)
        .collect::<Result<Vec<_>, _>>()?;
    let mut accepted_link_versions =
        super::link_projections::extract_accepted_versions(&mut data, &stored_columns)?;

    if let Some(column) = stored_columns
        .iter()
        .find(|column| is_ledger_backed(column) && data.contains_key(&column.name))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-698d671d164a",
            &[("v0", format!("{}", column_names.alias(&column.name)?))],
        ));
    }

    let mut columns = Vec::new();
    let mut logical_types = HashMap::new();
    for col_def in &stored_columns {
        let col_name = col_def.name.clone();
        let storage = Storage::of(&col_def.field_type).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d6c075c2ad9e",
                &[
                    ("v0", format!("{}", col_name)),
                    ("detail1", format!("Unsupported compound field type")),
                ],
            )
        })?;
        logical_types.insert(col_name.clone(), col_def.field_type.clone());
        columns.push((col_name, storage));
    }
    let column_types: HashMap<String, Storage> = columns.iter().cloned().collect();
    let mut raw_temporal_updates: Vec<(String, Option<String>, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    super::link_projections::reject_user_writes(&mut **tx, table_def.id, &data).await?;
    let conversions =
        crate::column_types::conversion::load(&mut **tx, table_def.id, &column_mappings).await?;
    crate::column_types::conversion::prepare_modes(&column_mappings, &mut data, |_| false, &column_names)?;
    crate::column_types::conversion::reject_user_writes(&column_mappings, &data, &column_names)?;
    enrich_phone_values(&mut data, &logical_types, &companions, phone_country, false)?;
    enrich_iban_values(&mut data, &logical_types, &companions)?;
    validate_credit_card_values(&mut data, &logical_types)?;
    validate_email_address_values(&mut data, &logical_types)?;
    validate_gtin_values(&mut data, &logical_types)?;
    crate::catalog::shared::option_aliases::resolve_option_alias_inputs(
        &mut **tx,
        table_def.id,
        &mut data,
    )
    .await?;
    validate_money_input(&data, &column_mappings)?;

    let source = crate::catalog::shared::table_source::load(&mut **tx, table_def.id).await?;
    source.validate_input(&data, &column_names)?;
    let qualified_table = source.read_sql();
    let physical_table = source.physical_relation();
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
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;

    // A link is a user column, named by its alias like any other.
    let user_columns: Vec<&String> = columns.iter().map(|(name, _)| name).collect();

    for key in data.keys() {
        if !user_columns.contains(&&key.to_string()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-9d4241e07afd",
                &[("v0", format!("{}", key))],
            ));
        }
    }
    let validations = load_runtime_validations(&mut **tx, table_def.id).await?;

    let mut scripts = sqlx::query!(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script,
                  script.enforcement
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
        table_def.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?
    .into_iter()
    .map(|row| {
        Ok(ScriptValidationRecord {
            id: row.id,
            target_column: row.target_column,
            script: row.script,
            enforcement: ScriptEnforcement::try_from(row.enforcement).map_err(crate::error::internal)?,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;

    let overridable = super::link_projections::overridable_values(&mut **tx, table_def.id).await?;
    super::script_overrides::validate_modes(&write_modes, &data, &column_names, |name| {
        super::script_overrides::target(name, &overridable, || {
            scripts.iter().any(|script| script.target_column == name && script.enforcement == ScriptEnforcement::Overridable)
        })
    })?;
    let mut required_columns = std::collections::HashSet::new();

    required_columns.insert("id".to_string());
    required_columns.insert("deleted".to_string());
    required_columns.insert("row_revision".to_string());
    for (name, field_type) in &logical_types {
        if crate::modules::company_directory::is_company_link(field_type)
            || *field_type == FieldType::CompanySource
        {
            required_columns.insert(name.clone());
        }
    }
    for script_record in &scripts {
        required_columns.insert(script_record.target_column.clone());
    }
    // A posting reposts from the whole row, so it reads what the request left out.
    let ledger_postings = crate::ledgers::posting::load(&mut **tx, table_def.id).await?;
    for posting in &ledger_postings {
        required_columns.extend(posting.row_columns().map(str::to_string));
    }
    for key in data.keys() {
        required_columns.insert(key.clone());
        if logical_types
            .get(key)
            .is_some_and(|field_type| *field_type == FieldType::PhoneExtension)
        {
            let phone_name = companions.parent_of(key).ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone extension '{key}' has no recorded parent column"
                ))
            })?;
            required_columns.insert(phone_name.to_string());
        }
    }

    let derived_model = crate::table_script::derived::DerivedModel::load(&mut tx, table_def.id).await?;
    required_columns.extend(derived_model.row_columns().map(str::to_owned));
    required_columns.extend(validations.keys().cloned());
    required_columns.extend(logical_types.keys().cloned());

    let (columns_clause, sources) = stored_row_select(
        &mut **tx,
        table_def.id,
        &required_columns,
        &logical_types,
        &column_mappings,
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
        read_stored_row(&current_row, &required_columns, &logical_types, &column_mappings)?;
    // A partial mode edit can omit the now-disabled custom selector. Clear
    // its COPIED link through the same review path as an explicit removal.
    let mut disabled_script_links = HashSet::new();
    if matches!(purpose, UpdatePurpose::Edit) {
        for column in &conversions {
            if !column.inherit_owner_rate && !data.contains_key(&column.rate)
                && current_row_data.get(&column.rate).and_then(Cell::link_id).is_some()
                && let Some(Cell::Text(mode)) = data.get(&column.rate_mode)
                && matches!(RateMode::parse(mode), Ok(RateMode::None | RateMode::Date))
            {
                if scripts.iter().any(|script| script.target_column == column.rate && script.enforcement == ScriptEnforcement::Overridable) {
                    // A stored manual link needs an explicit reset. Steel
                    // computes an automatic one before the review below.
                    disabled_script_links.insert(column.rate.clone());
                } else {
                    data.insert(column.rate.clone(), Cell::Empty);
                }
            }
        }
    }
    let rate_review = match (purpose, &review, effects_review.as_deref_mut()) {
        (UpdatePurpose::Restore { snapshot, .. }, _, _) => Some(RateReview {
            restore: Some(snapshot),
            inherited: review.as_ref().is_some_and(|approval| approval.owner.is_some()),
            ..Default::default()
        }),
        (UpdatePurpose::Edit, Some(approval), Some(effects)) => {
            Some(super::owner_move::rate_review(
                tx, table_def.id, &column_names, &conversions, &current_row_data, &mut data,
                &mut accepted_link_versions, approval, effects,
            ).await?)
        }
        _ => None,
    };
    // A full form save may echo the version shown for a suspended LOOKUP.
    // Its stored version can be older and still backs COPIED projections.
    // Do not treat that echo as acceptance of a new copy.
    if !accepted_link_versions.is_empty() && sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM table_row_lookup_suspensions
                       WHERE schema_id = $1 AND table_definition_id = $2 AND row_id = $3)",
    )
    .bind(schema_id).bind(table_def.id).bind(record_id)
    .fetch_one(&mut **tx).await.map_err(crate::error::internal)? {
        for column in &stored_columns {
            if column.link_mode == common::proto::kompress::table_definition::LinkMode::Lookup
                && accepted_link_versions.contains_key(&column.name)
                && data.get(&column.name).and_then(Cell::link_id)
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
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;
    crate::column_types::row_currency::settle_row_currencies(
        &mut *tx,
        table_def.id,
        &qualified_table,
        &column_mappings,
        &mut data,
        Some(record_id),
    )
    .await?;
    crate::modules::company_directory::check_company_sources(
        &mut tx, table_def.id, schema_id, &logical_types, &companions,
        &data, Some(&current_row_data),
    ).await?;

    // The restore planner has already excluded the fields the user chose
    // to keep. Replaying the entire snapshot would discard those choices.
    let terms = match purpose {
        UpdatePurpose::Refresh(plan) => Some(plan),
        UpdatePurpose::Restore { copies, .. } if !copies.changed.is_empty() => Some(copies),
        _ => None,
    };
    let mut link_writes = super::link_projections::resolve_writes_with_versions(
        &mut tx,
        table_def.id,
        &data,
        Some(&current_row_data),
        &accepted_link_versions,
    )
    .await?;
    if let Some(plan) = terms {
        plan.prepare(&mut link_writes, &data, &current_row_data)?;
    }
    // Keep explicit automatic/reset link choices in review, even though
    // their destinations become known only after evaluating Steel.
    let explicit_links = logical_types.iter().filter(|(name, kind)| {
        matches!(kind, FieldType::Link(_))
            && (data.contains_key(*name) || write_modes.contains_key(*name) || disabled_script_links.contains(*name))
    }).map(|(name, _)| name.clone()).collect::<Vec<_>>();
    let mut link_version_writes = link_writes.versions;
    let mut projection_writes = link_writes.projections;
    let stored_copies =
        super::link_projections::stored_copies(&mut **tx, table_def.id, &overridable, &[record_id]).await?;
    if let Some(plan) = terms {
        plan.supply_overrides(&mut data, &mut write_modes);
    }
    let (copied_values, manual_copies) = super::link_projections::settle_overrides(
        &overridable, &projection_writes, stored_copies.get(&record_id), &mut data, &write_modes,
    )?;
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
        crate::column_types::conversion::read_saved(&mut tx, &conversions, &sources, &source, record_id).await?;
    // In automatic and saved-rate modes the actual date belongs to the proof.
    // A full form may echo it or submit an empty selector on a mode change.
    let applied_dates = conversions.iter().zip(&saved_conversions)
        .filter_map(|(column, saved)| saved.accepted.map(|_| &column.rate_date))
        .collect::<HashSet<_>>();
    for (column, saved) in conversions.iter().zip(&saved_conversions) {
        let mode = match data.get(&column.rate_mode) {
            Some(Cell::Text(value)) => RateMode::parse(value).map_err(crate::error::internal)?,
            _ => saved.rate_mode,
        };
        if !matches!(mode, RateMode::None | RateMode::Rate) { continue }
        if !applied_dates.contains(&column.rate_date) {
            // A waiting group has no proof to replace the old date. Clear
            // the disabled input even when a partial edit omitted it.
            if matches!(saved.rate_mode, RateMode::Date | RateMode::DateAndRate)
                && data.get(&column.rate_date).is_none_or(|date| current_row_data.get(&column.rate_date) == Some(date))
            {
                data.insert(column.rate_date.clone(), Cell::Empty);
            }
            continue;
        }
        if let Some(date) = data.remove(&column.rate_date)
            && restore_from.is_none() && !date.is_empty()
            && current_row_data.get(&column.rate_date) != Some(&date)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument, "server-conversion-generated",
                &[("v0", column_names.alias(&column.rate_date)?.to_owned())],
            ));
        }
    }

    // Create final context by merging current data with updates
    let mut final_context_data = current_row_data.clone();
    final_context_data.extend(data.iter().map(|(key, value)| (key.clone(), value.clone())));
    for projection in &projection_writes {
        final_context_data.insert(projection.output_physical_name.clone(), projection.cell.clone());
    }
    final_context_data.extend(copied_values.iter().map(|(output, value)| (output.clone(), value.clone())));
    for (phone_name, field_type) in &logical_types {
        if *field_type != FieldType::Phone {
            continue;
        }
        let extension_name = companions
            .of(
                phone_name,
                crate::table_definition::models::companion_role::EXTENSION,
            )
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone column '{phone_name}' has no recorded extension column"
                ))
            })?;
        if final_context_data
            .get(extension_name)
            .is_some_and(|extension| !extension.is_empty())
            && !final_context_data
                .get(phone_name)
                .is_some_and(|phone| !phone.is_empty())
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-cf6efe7d3c88",
                &[
                    ("v0", format!("{}", extension_name)),
                    ("v1", format!("{}", phone_name)),
                ],
            ));
        }
    }

    let mut linked_inputs = crate::steel::snapshot::LinkedInputs::default();
    derived_model.check_presence(&mut tx, table_def.id, &validations, &final_context_data, &mut linked_inputs).await?;
    let order = derived_model.ordered_outputs()?;
    scripts.sort_by_key(|script| order.iter().position(|output| output == &script.target_column));

    // Execute and validate scripts for computed columns
    let mut ledger_effects_by_script = Vec::new();
    let stored_overrides = if scripts
        .iter()
        .any(|script| script.enforcement == ScriptEnforcement::Overridable)
    {
        super::script_overrides::overridden_columns(&mut **tx, table_def.id, record_id).await?
    } else {
        Vec::new()
    };
    // Per overridable column: the override it now holds, or none.
    let mut override_changes = Vec::new();
    let mut changed_columns: HashSet<String> = data.keys().cloned().collect();
    if let Some(plan) = terms {
        changed_columns.extend(plan.changed.iter().filter(|name| {
            final_context_data.get(*name).zip(current_row_data.get(*name))
                .is_some_and(|(new, old)| !old.same_value(new))
        }).cloned());
    }
    // An overridable value changes when what the row reads changes.
    for (output, value) in &copied_values {
        if current_row_data.get(output).is_some_and(|current| current.same_value(value)) {
            changed_columns.remove(output);
        } else {
            changed_columns.insert(output.clone());
        }
    }
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_label = column_names.alias(&target_column)?;

        let target_storage = columns
            .iter()
            .find(|(name, _)| name == &target_column)
            .map(|(_, storage)| *storage)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Script target column '{}' has no SQL type",
                    target_column
                ))
            })?;
        let target_mapping = column_mappings
            .iter()
            .find(|mapping| mapping.physical_name == target_column)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Script target column '{}' has no column mapping",
                    target_column
                ))
            })?;

        let decision = derived_model.decision(&mut tx, table_def.id, &target_column, &final_context_data, &mut linked_inputs).await?;
        let script_output = if decision == common::steel::presence::DerivationDecision::Empty
        {
            ledger_effects_by_script.push((script_id, Default::default()));
            Cell::Empty
        } else {
            // Execute script with current context
            let script_context = crate::steel::snapshot::prepare_script_context(
                &mut tx,
                script_record.id,
                &storage_schema_name,
                &table_name,
                Some(record_id),
                &final_context_data,
                &mut linked_inputs,
            )
            .await?;
            let script_result = execution::execute_script_with_reused_engine(
                script_record.script.clone(),
                script_context,
            )
            .await
            .map_err(|e| {
                error!("Script execution failed for '{}': {:?}", target_column, e);
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-bd3109af328e",
                    &[
                        ("v0", format!("{}", target_label)),
                        ("detail1", format!("{}", e)),
                    ],
                )
            })?;

            let (mut script_output_vec, effects) = script_result.into_values_and_ledger_effects();
            ledger_effects_by_script.push((script_id, effects));

            request_value(
                target_storage,
                target_mapping,
                script_output_vec
                    .pop()
                    .ok_or_else(|| crate::error::internal("Script returned no values"))?,
            )?
        };

        if script_record.enforcement == ScriptEnforcement::Overridable {
            // Leave untouched overridable columns and their historical override
            // records alone when neither the column nor its own-row inputs changed.
            let mode = write_modes.get(&target_column).copied();
            let touched = mode.is_some() || derived_model
                .own_row_inputs(&target_column)
                .iter()
                .any(|input| changed_columns.contains(*input)
                    || final_context_data.get(*input).zip(current_row_data.get(*input))
                        .is_some_and(|(new, old)| !old.same_value(new)));
            if !touched {
                continue;
            }
            let current = current_row_data.get(&target_column).ok_or_else(|| {
                crate::error::internal(format!("Current script value for '{target_column}' is missing"))
            })?;
            // A refresh pins the old link before Steel runs. Only an explicit
            // manual selection supplies a script value with that pin.
            let refresh_pin = target_mapping.generated_role.as_deref() == Some(companion_role::RATE)
                && mode != Some(OverrideWrite::Manual) && accepted_link_versions.contains_key(&target_column);
            let manual = super::script_overrides::resolve(
                mode, data.get(&target_column).filter(|_| !refresh_pin),
                stored_overrides.contains(&target_column).then_some(current),
            )?;
            let effective = if let Some(value) = manual {
                override_changes.push((
                    target_column.clone(),
                    Some(super::script_overrides::ScriptOverride::new(&target_column, &script_output, &value)),
                ));
                value
            } else {
                // Both explicit source selections and an omitted automatic
                // output whose inputs changed are computed by this transaction.
                if refresh_pin && current.link_id() != script_output.link_id() {
                    accepted_link_versions.remove(&target_column);
                }
                data.insert(target_column.clone(), script_output.clone());
                changed_columns.insert(target_column.clone());
                override_changes.push((target_column.clone(), None));
                script_output
            };
            final_context_data.insert(target_column.clone(), effective);
            super::link_projections::refresh_calculated_link(
                &mut tx, table_def.id, &derived_model, &target_column, &mut final_context_data,
                Some(&current_row_data), &accepted_link_versions, &mut link_version_writes, &mut projection_writes, &manual_copies,
            ).await?;
            continue;
        }
        if let Some(user_value) = data.get(&target_column) {
            // Case A: Column is being updated - validate user input against script output
            if !values_match(
                user_value,
                &script_output,
                target_mapping,
                ComparedValueSource::Request,
            )? {
                let (script, script_inputs) = crate::steel::snapshot::import_script_details(
                    &mut tx, script_record.id, &script_record.script, &storage_schema_name,
                    &table_name, Some(record_id), &final_context_data, decision, &mut linked_inputs,
                ).await;
                return Err(common::grpc_error::with_import_row_problem(computed_value_mismatch_status(
                    "server-detail-03b9bf6b9b80",
                    &[
                        ("v0", format!("{}", target_label)),
                        ("v1", format!("{}", script_output)),
                        ("v2", format!("{}", user_value)),
                    ],
                ),
                    &common::proto::kompress::tables_data::ImportRowProblem {
                        title: crate::i18n::text_args("server-import-calculated-mismatch", &[]),
                        column: target_label.to_owned(),
                        received: Some(user_value.to_string()),
                        database: crate::i18n::text_args("server-import-calculated-database", &[("column", target_label.to_owned()), ("value", script_output.to_string())]),
                        help: crate::i18n::text_args("server-import-calculated-help", &[("column", target_label.to_owned())]),
                        script,
                        script_inputs,
                        ..Default::default()
                    }));
            }
        } else {
            let current_value = current_row_data
                .get(&target_column)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Current value for '{}' is missing from fetched row data",
                        target_column
                    ))
                })?;

            if !values_match(
                &current_value,
                &script_output,
                target_mapping,
                ComparedValueSource::StoredRow,
            )? {
                // The server computes for this writer: store the new result.
                if computed == ComputedValues::Server {
                    data.insert(target_column.clone(), script_output.clone());
                    changed_columns.insert(target_column.clone());
                    final_context_data.insert(target_column.clone(), script_output);
                    super::link_projections::refresh_calculated_link(
                        &mut tx, table_def.id, &derived_model, &target_column, &mut final_context_data,
                        Some(&current_row_data), &accepted_link_versions, &mut link_version_writes, &mut projection_writes, &manual_copies,
                    ).await?;
                    continue;
                }
                let (script, script_inputs) = crate::steel::snapshot::import_script_details(
                    &mut tx, script_record.id, &script_record.script, &storage_schema_name,
                    &table_name, Some(record_id), &final_context_data, decision, &mut linked_inputs,
                ).await;
                return Err(common::grpc_error::with_import_row_problem(computed_value_mismatch_status(
                    "server-detail-75555d3e4e5c",
                    &[
                        ("v0", format!("{}", target_label)),
                        ("v1", format!("{}", current_value)),
                        ("v2", format!("{}", script_output)),
                        ("v3", format!("{}", target_label)),
                    ],
                ),
                    &common::proto::kompress::tables_data::ImportRowProblem {
                        title: crate::i18n::text_args("server-import-calculated-mismatch", &[]),
                        column: target_label.to_owned(),
                        received: Some(current_value.to_string()),
                        database: crate::i18n::text_args("server-import-calculated-database", &[("column", target_label.to_owned()), ("value", script_output.to_string())]),
                        help: crate::i18n::text_args("server-import-calculated-help", &[("column", target_label.to_owned())]),
                        script,
                        script_inputs,
                        ..Default::default()
                    }));
            }
        }
        final_context_data.insert(target_column.clone(), script_output);
        super::link_projections::refresh_calculated_link(
            &mut tx, table_def.id, &derived_model, &target_column, &mut final_context_data,
            Some(&current_row_data), &accepted_link_versions, &mut link_version_writes, &mut projection_writes, &manual_copies,
        ).await?;
    }
    // Only the exchange can construct Received. Its binding is verified on
    // this transaction before commit, including for partial conflict imports.
    // The owner check below is independent and still applies to every writer.
    let shop_exchange = cfg!(feature = "custom_eshop") && computed == ComputedValues::Server
        && capability_values.is_some_and(|options| options.eshop.is_some());
    if matches!(purpose, UpdatePurpose::Edit) && !shop_exchange && !resolved.is_global && source.storage.is_none() {
        let links = PhysicalRow::from_storage(explicit_links.into_iter().filter_map(|name| {
            data.get(&name).cloned().map(|value| (name, value))
        }).collect());
        super::owner_move::guard_replacements(
            tx, table_def.id, lifecycle.owner_link_column.as_deref(), &current_row_data, &links,
            &accepted_link_versions, !conversions.is_empty(), review.as_ref(), effects_review.as_deref_mut(),
        ).await?;
    }
    validate_post_input(&validations, &column_types, &final_context_data)?;

    crate::modules::company_directory::check_company_sources(
        &mut tx, table_def.id, schema_id, &logical_types, &companions,
        &data, Some(&current_row_data),
    ).await?;

    crate::capabilities::registry()
        .row(
            &mut tx,
            crate::capabilities::RowPhase::BeforeWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                record_id: Some(record_id),
                revision: current_revision,
                actor_id: selected_by_user_id,
                previous: Some(&current_row_data),
                changes: Some(&data),
                options: capability_values,
            },
        )
        .await?;

    crate::column_types::row_currency::hold_locked_sources(
        &mut tx,
        table_def.id,
        &column_mappings,
        &data,
        Some(&current_row_data),
    )
    .await?;
    crate::column_types::row_currency::guard_source_currency_change(
        &mut tx,
        table_def.id,
        record_id,
        &column_mappings,
        &current_row_data,
        &data,
    )
    .await?;

    let written_changes = data.clone();

    let owners = crate::tables_data::row_locks::guard_write_owners(
        &mut tx, table_def.id, &lifecycle, Some(&current_row_data), &data,
    )
    .await?;

    let owner_version = super::link_positions::owner_version(
        tx, table_def.id, lifecycle.owner_link_column.as_deref(), owners.as_ref(), &data, Some(&current_row_data),
    ).await?;
    // Combined corrections validate their own preview for the entire transaction.
    let reviewed_owner = review.as_ref().and_then(|approval| approval.owner.as_ref());
    if owner_version.is_some() && reviewed_owner.is_none()
        && (!matches!(purpose, UpdatePurpose::CorrectLedgers(_)) || conversions.iter().any(|column| column.inherit_owner_rate))
    {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-owner-move-review-required"));
    }
    if let Some(owner_review) = reviewed_owner {
        let destination = lifecycle.owner_link_column.as_ref()
            .and_then(|column| data.get(column))
            .and_then(crate::tables_data::row_locks::linked_row_id);
        let matches = owners.as_ref().and_then(|owners| owners.levels.first())
            .is_some_and(|level| level.rows.iter().any(|owner| {
                owner.id == owner_review.id && owner.revision == owner_review.revision
            }));
        if !matches || destination != Some(owner_review.id) || owner_version.is_none() {
            return Err(stale_move());
        }
    }
    let history = EditHistory {
        owners,
        shared,
        conversions: &conversions,
        saved_conversions: &saved_conversions,
        restore_from,
        already_preserved: matches!(purpose, UpdatePurpose::Restore { already_preserved: true, .. }),
        target: &resolved,
        source: &source,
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

    let reviewed_link_ids = (review.is_some() && !accepted_link_versions.is_empty()).then(|| {
        accepted_link_versions.keys().filter_map(|column| {
            let id = data.get(column)?.link_id()?;
            Some((column.as_str(), id))
        }).collect::<HashMap<_, _>>()
    });

    // Build parameterized UPDATE query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut assignments = Vec::new();
    let mut param_idx = 1;

    for (col, cell) in data.into_inner() {
        let column_label = column_names.alias(&col)?;
        let sql_column_name = col.as_str();

        // Determine storage for proper parameter binding
        let storage = columns
            .iter()
            .find(|(name, _)| name == &col)
            .map(|(_, storage)| *storage)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b201b9e8514a",
                    &[("v0", format!("{}", column_label))],
                )
            })?;

        let column = BoundColumn {
            label: column_label,
            storage,
            mapping: column_mappings
                .iter()
                .find(|mapping| mapping.physical_name == col),
        };
        match bind_cell(&mut params, cell, &column, user_timezone)? {
            Some((raw_value, source_timezone)) => raw_temporal_updates.push((
                sql_column_name.to_string(),
                Some(raw_value),
                source_timezone,
            )),
            None if matches!(storage, Storage::Temporal(_)) => {
                raw_temporal_updates.push((sql_column_name.to_string(), None, None));
            }
            None => {}
        }

        let value = source.write_parameter(sql_column_name, param_idx);
        assignments.push((col, value));
        param_idx += 1;
    }

    let writes_links = !link_version_writes.is_empty();
    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        let value = super::link_positions::version_parameter(
            owner_version.as_ref(), &version_column, version, param_idx,
        );
        assignments.push((version_column, value));
        param_idx += 1;
    }
    params
        .add(record_id)
        .map_err(|e| crate::error::internal(format!("Failed to add record_id parameter: {}", e)))?;

    // Compare the values the UPDATE will store. This includes the actual link
    // pins, stored overrides and normalized temporal values, even on a full save.
    let mut changed = Vec::new();
    let mut moved_links = BTreeSet::new();
    if !assignments.is_empty() {
        let comparisons = assignments
            .iter()
            .map(|(column, value)| format!("{} IS DISTINCT FROM {value}", quote(column)))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT ARRAY[{comparisons}] FROM {physical_table} WHERE id = ${param_idx} AND ({})",
            source.scope_predicate()
        );
        let differences =
            sqlx::query_scalar_with::<_, Vec<bool>, _>(sqlx::AssertSqlSafe(sql), params.clone())
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        for ((column, _), differs) in assignments.iter().zip(differences) {
            if differs {
                if logical_types.get(column).and_then(FieldType::link_target).is_some() {
                    moved_links.insert(column.clone());
                }
                changed.push(column.clone());
            }
        }
    }
    // Changing how a value is maintained changes its future behaviour
    // even when a formula happens to return the same amount today.
    for (column, manual) in &override_changes {
        if stored_overrides.contains(column) != manual.is_some() && !changed.contains(column) {
            changed.push(column.clone());
        }
    }
    // Advancing a company version changes the protected reference even
    // when the directory id and all visible values stay the same.
    for name in accepted_link_versions.keys() {
        if logical_types.get(name).is_some_and(crate::modules::company_directory::is_company_link)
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

    let mut set_clauses = assignments
        .into_iter()
        .map(|(column, value)| format!("{} = {value}", quote(&column)))
        .collect::<Vec<_>>();

    // A rate-only correction must still create a new source-row revision so
    // the replacement posting and its evidence identify a distinct fact.
    if set_clauses.is_empty() && (capability_options.is_some() || terms.is_some()) {
        set_clauses.push("\"row_revision\" = \"row_revision\"".to_string());
    }

    let save_context = crate::column_types::conversion::SaveContext {
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        source: &source,
        names: &column_names,
        record_id,
        actor: selected_by_user_id,
    };
    if set_clauses.is_empty() {
        let has_waiting_conversion = saved_conversions
            .iter()
            .zip(&conversions)
            .any(|(row, column)| row.is_waiting(column));
        if has_waiting_conversion || (rate_review.is_some() && !conversions.is_empty()) {
            let mut plan = crate::column_types::conversion::plan_settlement(
                &mut tx,
                &conversions,
                &sources,
                &save_context,
                Some(&saved_conversions),
                rate_review.as_ref(),
            )
            .await?;
            if !plan.is_empty() {
                super::rate_cascade::guard_calculations(
                    &save_context, &derived_model, &ledger_postings, plan.changed_columns(),
                )?;
                history.before_settlement(&mut tx, &mut plan, false).await?;
                crate::column_types::conversion::apply_settlement(&mut tx, plan, &save_context)
                    .await?;
                super::rate_cascade::after_settlement(
                    tx, &save_context, &conversions, &saved_conversions, rate_review.as_ref(),
                    effects_review.as_deref_mut(),
                ).await?;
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
                    super::script_overrides::warnings(&mut **tx, table_def.id, record_id).await?;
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
            value_overrides: super::script_overrides::warnings(
                &mut **tx,
                table_def.id,
                record_id,
            )
            .await?,
        });
    }

    // A move can leave every money value unchanged. Check the original
    // membership before the link moves, and the destination after the write.
    let moved_amounts = if moved_links.is_empty() {
        Vec::new()
    } else {
        let amounts = super::rate_cascade::line_amounts(tx, &save_context, &conversions, &derived_model).await?;
        // Changing which product a line reads can change its projected cost
        // without changing which invoice the line belongs to.
        for amount in &amounts {
            if amount.projected && moved_links.contains(&amount.physical_name) {
                moved_links.insert(amount.output.clone());
            }
        }
        let inputs = super::rate_cascade::line_inputs(&amounts, &current_row_data);
        super::rate_cascade::guard_stored_calculations(tx, &save_context, &inputs, Some(&moved_links)).await?;
        amounts
    };
    let wrote_data = !changed.is_empty();
    if wrote_data {
        let mut affected = changed.iter().cloned().collect::<BTreeSet<_>>();
        affected.extend(accepted_link_versions.keys().cloned());
        affected.extend(
            projection_writes
                .iter()
                .map(|projection| projection.output_physical_name.clone()),
        );
        // A conversion may settle after the UPDATE. Account for all its
        // possible outputs while the pre-edit row can still be saved.
        if let Some(rates) = &rate_review {
            for column in &conversions {
                if rates.refresh.contains(&column.accepted) || (rates.inherited && column.inherit_owner_rate) {
                    affected.insert(column.rate_mode.clone());
                }
            }
        }
        let outputs = crate::column_types::conversion::outputs_reached(
            &conversions,
            &saved_conversions,
            &affected,
            source.history() == HistoryPolicy::ManagedVersions,
        );
        affected.extend(outputs);
        history.before_write(&mut tx, affected).await?;
    }

    // Execute the UPDATE query
    let set_clause = set_clauses.join(", ");
    let sql = format!(
        "UPDATE {} SET {} WHERE id = ${} AND ({}) RETURNING id, row_revision",
        physical_table,
        set_clause,
        param_idx,
        source.scope_predicate()
    );

    let result = sqlx::query_as_with::<_, (i64, i64), _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_optional(&mut **tx)
        .await;

    let (updated_id, source_row_revision) = match result {
        Ok(Some(id)) => id,
        Ok(None) => {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-60de363f3674",
            ));
        }
        Err(e) => {
            if let Some(status) = crate::tables_data::row_locks::immutability_status(&e) {
                return Err(status);
            }
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) = duplicate_value_status(&e, &table_name, &column_mappings) {
                return Err(status);
            }
            if let Some(status) =
                crate::capabilities::registry().storage_error(&e, &capability_state)
            {
                return Err(status);
            }
            // These two say what the caller's own value was wrong about and
            // name no column, so the database's wording is safe to pass on.
            if let Some(db_err) = e.as_database_error()
                && matches!(db_err.code().as_deref(), Some("22P02" | "22003"))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b2f87e98cc99",
                    &[("v0", format!("{}", db_err.message()))],
                ));
            }
            // A database error names columns physically, so it is logged for
            // the operator and summarised for the caller.
            tracing::error!(error = %e, table = %table_name, "Row update failed");
            // A concurrent-write conflict names no column; its SQLSTATE makes
            // the failure `Aborted` so the caller reloads and retries.
            if let Some(db_err) = e.as_database_error()
                && let Some(code) = db_err.code()
                && matches!(&*code, "40001" | "40P01")
            {
                return Err(crate::error::internal(format!(
                    "Failed to update the row: SQLSTATE {code}"
                )));
            }
            return Err(crate::error::internal("Failed to update the row"));
        }
    };

    if writes_links && wrote_data {
        super::link_positions::after_write(tx, table_def.id, &source, updated_id, Some(&changed)).await?;
    }
    if let Some(plan) = terms {
        plan.save(tx, table_def.id, updated_id).await?;
    }
    if !moved_amounts.is_empty() {
        let inputs = super::rate_cascade::line_inputs(&moved_amounts, &final_context_data);
        super::rate_cascade::guard_stored_calculations(tx, &save_context, &inputs, Some(&moved_links)).await?;
    }

    #[cfg(feature = "custom_eshop")]
    let stock = crate::modules::eshop::StockTarget::lock(&mut tx, capability_values).await?;
    if let Some(effects) = effects_review.as_deref_mut() {
        effects.capture(tx, table_def.id, updated_id, &final_context_data).await?;
    }
    let mut touched_ledger_targets = std::collections::BTreeSet::new();
    for (script_id, effects) in ledger_effects_by_script {
        let origin = crate::ledgers::ContributionOrigin::Script(script_id);
        crate::ledgers::numeric::reconcile_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            source_row_revision,
            origin,
            &final_context_data,
            &effects.quantity,
            &mut touched_ledger_targets,
        )
        .await?;
        crate::ledgers::boolean::reconcile_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            origin,
            &final_context_data,
            &effects.boolean,
            &mut touched_ledger_targets,
        )
        .await?;
        crate::ledgers::enumeration::reconcile_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            origin,
            &final_context_data,
            &effects.enumeration,
            &mut touched_ledger_targets,
        )
        .await?;
    }
    crate::ledgers::posting::reconcile(
        &mut tx,
        &profile_name,
        table_def.id,
        updated_id,
        source_row_revision,
        &final_context_data,
        &ledger_postings,
        &mut touched_ledger_targets,
    )
    .await?;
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
    for (target_column, entry) in &override_changes {
        match entry {
            Some(entry) => {
                super::script_overrides::upsert(&mut **tx, table_def.id, updated_id, entry)
                    .await?
            }
            None => {
                super::script_overrides::delete(&mut **tx, table_def.id, updated_id, target_column)
                    .await?
            }
        }
    }
    crate::ledgers::refresh::recompute_targets(&mut tx, &profile_name, &touched_ledger_targets)
        .await?;
    #[cfg(feature = "custom_eshop")]
    if let Some(stock) = stock {
        stock.finish(&mut tx, &touched_ledger_targets).await?;
    }
    let value_overrides =
        super::script_overrides::warnings(&mut **tx, table_def.id, updated_id).await?;

    for (physical_column, raw_value, source_timezone) in raw_temporal_updates {
        if let Some(raw_value) = raw_value {
            sqlx::query!(
                r#"INSERT INTO table_temporal_raw_values
                   (table_definition_id, row_id, physical_column, raw_value, source_timezone)
                   VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (table_definition_id, row_id, physical_column)
                   DO UPDATE SET raw_value = EXCLUDED.raw_value,
                                 source_timezone = EXCLUDED.source_timezone"#,
                table_def.id,
                updated_id,
                physical_column,
                raw_value,
                source_timezone,
            )
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to store raw temporal value: {}", error))
            })?;
        } else {
            sqlx::query!(
                "DELETE FROM table_temporal_raw_values WHERE table_definition_id = $1 AND row_id = $2 AND physical_column = $3",
                table_def.id,
                updated_id,
                physical_column,
            )
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to clear raw temporal value: {}", error)))?;
        }
    }

    let mut settlement_plan = crate::column_types::conversion::plan_settlement(
        &mut tx,
        &conversions,
        &sources,
        &save_context,
        Some(&saved_conversions),
        rate_review.as_ref(),
    )
    .await?;
    #[cfg(feature = "custom_eshop")]
    if shared && !wrote_data && settlement_plan.changed_columns().is_empty() {
        crate::modules::eshop::unchanged(
            &mut tx, schema_id, table_def.id, record_id, current_revision, source_row_revision,
        ).await?;
    }
    super::rate_cascade::guard_calculations(
        &save_context, &derived_model, &ledger_postings, settlement_plan.changed_columns(),
    )?;
    history.before_settlement(&mut tx, &mut settlement_plan, wrote_data).await?;
    crate::column_types::conversion::apply_settlement(&mut tx, settlement_plan, &save_context)
        .await?;
    if !conversions.is_empty() {
        super::rate_cascade::after_settlement(
            tx, &save_context, &conversions, &saved_conversions, rate_review.as_ref(),
            effects_review.as_deref_mut(),
        ).await?;
    }

    let revision_sql = format!(
        "SELECT row_revision FROM {} current_source WHERE id = $1",
        qualified_table
    );
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql.clone()))
        .bind(updated_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read updated row revision: {}", error))
        })?;
    let capability_output = crate::capabilities::registry()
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
                changes: Some(&written_changes),
                options: capability_values,
            },
        )
        .await?;
    crate::modules::accounting::posting::sync_after_parent_update(
        &mut tx,
        table_def.id,
        updated_id,
        &current_row_data,
        &written_changes,
        selected_by_user_id,
    )
    .await?;
    if let Some(effects) = effects_review {
        effects.finish(tx, &touched_ledger_targets).await?;
    }
    // Posting can set the row's conversion link.
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(updated_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        &table_name,
        updated_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist search indexing job: {error}"))
    })?;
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
        updated_id,
        row_revision,
        module_records: Vec::new(),
        value_overrides,
    };
    crate::capabilities::registry().decorate_response(
        &capability_output,
        &mut crate::capabilities::RowResponse::Update(&mut response),
    );
    Ok(response)
}
