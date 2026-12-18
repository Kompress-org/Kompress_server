use crate::db::DatabaseContext;
// src/tables_data/grpc.rs

use crate::search::IndexCommand;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::jwt::Claims;
use crate::auth::rbac::{self, action};
use crate::catalog::shared::table_resolution::{
    GLOBAL_SCHEMA_NAME, require_data_scope, resolve_visible_table,
};
use crate::column_types::phone_number::validate_phone_country;
use crate::column_types::temporal::validate_timezone;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_profile_scope,
};
use crate::tables_data::audit_events::{
    RowAuditEventKind as AuditKind, RowAuditEventRecord, list_row_audit_events_limited,
    list_schema_audit_events_limited,
};
use crate::tables_data::operations::get_last_table_data::{
    get_adjacent_table_data_with_resolved, get_last_table_data_with_resolved,
};
use crate::tables_data::operations::get_table_data::load_table_data_version_with_resolved;
use crate::tables_data::operations::get_table_data_by_position::get_table_data_by_position_with_resolved;
use crate::tables_data::operations::get_table_data_count::get_table_data_count_with_resolved;
use crate::tables_data::operations::{owned_history, row_versioning};
use crate::tables_data::operations::{
    delete_table_data, post_table_data_idempotent_for_timezone,
    put_table_data_for_actor_timezone,
    table_update_impact,
};
use crate::tables_data::row_locks::FreezeState;
use crate::tables_data::{RowLifecycleOutcome, freeze_row, retire_row, seal_row, unfreeze_row, unretire_row};
use common::proto::kompress::common::CountResponse;
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{resolve_row_currency_request, ResolveRowCurrencyRequest, ResolveRowCurrencyResponse};
use common::proto::kompress::tables_data::{
    DataMenuState, GetDataMenuRequest, PutDataMenuRequest, RecordChange, WatchRecordChangesRequest,
    AbortTableDataImportRequest, AbortTableDataImportResponse, BeginTableDataImportRequest,
    BeginTableDataImportResponse, SaveRowVersionRequest, SaveRowVersionResponse,
    CommitTableDataImportRequest, CommitTableDataImportResponse, DeleteTableDataRequest,
    DeleteTableDataResponse, GetAdjacentTableDataRequest, GetAdjacentTableDataResponse,
    GetLastTableDataRequest, GetLastTableDataResponse, GetTableDataByPositionRequest,
    GetTableDataCountRequest, GetTableDataRequest, GetTableDataResponse,
    ListAuditEventsResponse, ListRowAuditEventsRequest, ListSchemaAuditEventsRequest,
    LookupRestoreRequest, LookupRestoreResponse,
    RecordDuplicateRequest, RecordDuplicateResponse,
    LedgerSourcesRequest, LedgerSourcesResponse, LedgerCorrectionRequest, LedgerCorrectionResponse,
    CopiedFieldsRequest, CopiedFieldsResponse, OwnerMovePreview,
    RowAuditEvent, RowAuditEventKind, RowFreezeState, RowLifecycleActionRequest,
    RowLifecycleActionResponse,
    GetTableDataVersionRequest, PostAccountingTableDataRequest, PostConvertedTableDataRequest, PostTableDataRequest, PutConvertedTableDataRequest,
    PostTableDataResponse, PutAccountingTableDataRequest, PutTableDataConfirmedRequest,
    PutTableDataRequest, PutTableDataResponse, StageTableDataImportRequest,
    StageTableDataImportResponse, TableUpdateImpactRequest, TableUpdateImpactResponse,
};
use jiff::{SignedDuration, Timestamp};
use std::collections::HashSet;
use uuid::Uuid;

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
const OPERATION_CREATED_AT_HEADER: &str = "operation-created-at";
const MAX_OPERATION_AGE: SignedDuration = SignedDuration::from_hours(24);
const MAX_FUTURE_CLOCK_SKEW: SignedDuration = SignedDuration::from_hours(1);

#[derive(Debug)]
pub struct TablesDataService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

pub(crate) async fn read_authorized_table_data(
    db_pool: &DatabaseContext,
    request: Request<GetTableDataRequest>,
) -> Result<Response<GetTableDataResponse>, Status> {
    let role = rbac::role_of(db_pool, &request).await?;
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    let resolved = rbac::guard::authorize_table_read_for_role(
        db_pool,
        &role,
        &request.get_ref().profile_name,
        &request.get_ref().table_name,
    )
    .await?;
    let readable_link_targets =
        readable_link_targets(db_pool, &role, resolved.table_definition_id).await?;
    let preferences =
        load_user_table_preferences(db_pool, rbac::guard::claims(&request)?.sub).await?;
    crate::catalog::shared::table_resolution::require_data_scope(
        db_pool,
        &request.get_ref().profile_name,
    )
    .await?;
    let request = request.into_inner();
    let response = load_table_data_version_with_resolved(
        db_pool,
        &read_plans,
        request.profile_name,
        resolved,
        request.id,
        0,
        &preferences.timezone,
        Some(&readable_link_targets),
    )
    .await?;
    Ok(Response::new(response))
}

/// Authorizes one data-plane action against the table named in the request,
/// resolved to its family root, and returns the acting user.
pub(crate) async fn authorize_table_action<T>(
    db_pool: &DatabaseContext,
    request: &Request<T>,
    profile_name: &str,
    table_name: &str,
    action: &str,
) -> Result<Uuid, Status> {
    rbac::authorize_table(db_pool, request, profile_name, table_name, action).await?;

    let claims = request
        .extensions()
        .get::<Claims>()
        .ok_or(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-3cef941d4635",
        ))?;
    Ok(claims.sub)
}

fn require_positive_row_id(id: i64) -> Result<(), Status> {
    if id <= 0 {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-b89bcb2411b4"));
    }
    Ok(())
}

impl TablesDataService {
    async fn run_copied_fields(
        &self,
        request: Request<CopiedFieldsRequest>,
        apply: bool,
    ) -> Result<Response<CopiedFieldsResponse>, Status> {
        let actor = rbac::claims(&request)?.sub;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let _plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let result = super::operations::copied_fields::run(
            &self.db_pool, &self.indexer_tx, &role, actor, &preferences, request.into_inner(), apply,
        ).await?;
        Ok(Response::new(result))
    }

    async fn run_correction(
        &self,
        request: Request<LedgerCorrectionRequest>,
        apply: bool,
    ) -> Result<Response<LedgerCorrectionResponse>, Status> {
        let actor = rbac::claims(&request)?.sub;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let response = super::operations::ledger_correction::correct(
            &self.db_pool, &self.indexer_tx, &role, actor, &preferences, request.into_inner(), apply,
        ).await?;
        Ok(Response::new(response))
    }

    async fn run_duplicate(
        &self,
        request: Request<RecordDuplicateRequest>,
        operation: Option<Uuid>,
    ) -> Result<Response<RecordDuplicateResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let response = crate::tables_data::operations::record_duplicate::duplicate(
            &self.db_pool, request.into_inner(), actor, &role, &preferences, &self.indexer_tx, operation,
        ).await?;
        Ok(Response::new(response))
    }

    async fn restore_version(
        &self,
        request: Request<common::proto::kompress::tables_data::RowRestoreRequest>,
        apply: bool,
    ) -> Result<Response<common::proto::kompress::tables_data::RowRestoreResponse>, Status> {
        let args = request.get_ref();
        let _plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let table = rbac::guard::authorize_table_read_for_role(
            &self.db_pool, &role, &args.profile_name, &args.table_name,
        ).await?;
        let actor = authorize_table_action(
            &self.db_pool, &request, &args.profile_name, &args.table_name, action::UPDATE,
        ).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let response = crate::tables_data::operations::row_restore::run(
            &self.db_pool, request.into_inner(), table.table_definition_id, actor, &role,
            &preferences.phone_country, &self.indexer_tx, apply,
        ).await?;
        Ok(Response::new(response))
    }

    async fn authorize_lifecycle_action(
        &self,
        request: &Request<RowLifecycleActionRequest>,
    ) -> Result<Uuid, Status> {
        let args = request.get_ref();
        require_positive_row_id(args.id)?;
        authorize_table_action(
            &self.db_pool,
            request,
            &args.profile_name,
            &args.table_name,
            action::UPDATE,
        )
        .await
    }
}

impl From<RowLifecycleOutcome> for RowLifecycleActionResponse {
    fn from(outcome: RowLifecycleOutcome) -> Self {
        let freeze_state = match outcome.freeze_state {
            FreezeState::Open => RowFreezeState::Open,
            FreezeState::Frozen => RowFreezeState::Frozen,
            FreezeState::Sealed => RowFreezeState::Sealed,
        };
        Self {
            row_revision: outcome.row_revision,
            freeze_state: freeze_state.into(),
            retired_at: outcome.retired_at.map(|at| at.to_string()),
        }
    }
}

fn audit_kind_filter(value: i32) -> Result<Option<AuditKind>, Status> {
    let kind = RowAuditEventKind::try_from(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c11f8b5b0c77"))?;
    Ok(Some(match kind {
        RowAuditEventKind::Unspecified => return Ok(None),
        RowAuditEventKind::VersionSaved => AuditKind::VersionSaved,
        RowAuditEventKind::RowFrozen => AuditKind::RowFrozen,
        RowAuditEventKind::RowUnfrozen => AuditKind::RowUnfrozen,
        RowAuditEventKind::RowSealed => AuditKind::RowSealed,
        RowAuditEventKind::RowRetired => AuditKind::RowRetired,
        RowAuditEventKind::RowUnretired => AuditKind::RowUnretired,
        RowAuditEventKind::LookupsRestored => AuditKind::LookupsRestored,
        RowAuditEventKind::RowSoftDeleted => AuditKind::RowSoftDeleted,
        RowAuditEventKind::PeriodClosed => AuditKind::PeriodClosed,
        RowAuditEventKind::PeriodReopened => AuditKind::PeriodReopened,
        RowAuditEventKind::ProfileApproved => AuditKind::ProfileApproved,
    }))
}

impl From<RowAuditEventRecord> for RowAuditEvent {
    fn from(record: RowAuditEventRecord) -> Self {
        let event = record.event;
        let kind = match event.event_kind {
            AuditKind::VersionSaved => RowAuditEventKind::VersionSaved,
            AuditKind::RowFrozen => RowAuditEventKind::RowFrozen,
            AuditKind::RowUnfrozen => RowAuditEventKind::RowUnfrozen,
            AuditKind::RowSealed => RowAuditEventKind::RowSealed,
            AuditKind::RowRetired => RowAuditEventKind::RowRetired,
            AuditKind::RowUnretired => RowAuditEventKind::RowUnretired,
            AuditKind::LookupsRestored => RowAuditEventKind::LookupsRestored,
            AuditKind::RowSoftDeleted => RowAuditEventKind::RowSoftDeleted,
            AuditKind::PeriodClosed => RowAuditEventKind::PeriodClosed,
            AuditKind::PeriodReopened => RowAuditEventKind::PeriodReopened,
            AuditKind::ProfileApproved => RowAuditEventKind::ProfileApproved,
        };
        Self {
            id: record.id,
            table_definition_id: event.table_definition_id,
            row_id: event.row_id,
            event_kind: kind.into(),
            actor_id: event.actor_id.map(|actor| actor.to_string()),
            occurred_at: record.occurred_at.to_string(),
            row_revision: event.row_revision,
            version_number: event.version_number,
            reason: event.reason,
            details_json: event.details.to_string(),
        }
    }
}

async fn readable_link_targets(
    db_pool: &DatabaseContext,
    role: &str,
    source_table_id: i64,
) -> Result<HashSet<i64>, Status> {
    let targets = sqlx::query_scalar!(
        r#"SELECT DISTINCT target.id AS "target_table_id!"
           FROM table_definition_links link
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1 AND target.deleted = FALSE"#,
        source_table_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Linked table lookup failed: {error}")))?;
    let mut readable = HashSet::new();
    for target_table_id in targets {
        if rbac::may_read_table_definition(db_pool, role, target_table_id).await? {
            readable.insert(target_table_id);
        }
    }
    Ok(readable)
}

/// Validates the client operation timestamp to bound the accepted replay window.
///
/// The timestamp deliberately does not identify the request: actor, idempotency key, and payload
/// do that. A timestamp difference must not turn an otherwise safe retry into a payload conflict.
/// Clients should still preserve the original timestamp so stale operations cannot extend their
/// own replay window.
pub(crate) fn require_post_operation<T>(
    request: &Request<T>,
    now: Timestamp,
) -> Result<Uuid, Status> {
    let idempotency_key = request
        .metadata()
        .get(IDEMPOTENCY_KEY_HEADER)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8fd58f263b0e",
                &[("v0", format!("{}", IDEMPOTENCY_KEY_HEADER))],
            )
        })?
        .to_str()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-78c3f34d7749"))
        .and_then(|value| {
            Uuid::parse_str(value).map_err(|_| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-728842f285b3")
            })
        })?;

    let operation_created_at = request
        .metadata()
        .get(OPERATION_CREATED_AT_HEADER)
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-8fd58f263b0e",
                &[("v0", format!("{}", OPERATION_CREATED_AT_HEADER))],
            )
        })?
        .to_str()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-b78f705e927b"))?
        .parse::<Timestamp>()
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-8e3e97f951a3"))?;

    let age = now.duration_since(operation_created_at);
    if age > MAX_OPERATION_AGE {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-f3280b1a34bd",
        ));
    }
    if age < -MAX_FUTURE_CLOCK_SKEW {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-0085437c4245",
        ));
    }

    Ok(idempotency_key)
}

pub(crate) struct UserTablePreferences {
    pub(crate) timezone: String,
    pub(crate) phone_country: String,
}

pub(crate) async fn load_user_table_preferences(
    db_pool: &sqlx::PgPool,
    user_id: Uuid,
) -> Result<UserTablePreferences, Status> {
    let preferences = sqlx::query!(
        "SELECT timezone, phone_country FROM users WHERE id = $1",
        user_id,
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load user preferences: {}", error)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-eef4a543bd2b"))?;
    validate_timezone(&preferences.timezone).map_err(|error| {
        crate::error::internal(format!(
            "Stored user timezone is invalid: {}",
            error.message()
        ))
    })?;
    validate_phone_country(&preferences.phone_country).map_err(|error| {
        crate::error::internal(format!(
            "Stored user phone country is invalid: {}",
            error.message()
        ))
    })?;
    Ok(UserTablePreferences {
        timezone: preferences.timezone,
        phone_country: preferences.phone_country,
    })
}

async fn ensure_pricing_conversion_links(
    db: &DatabaseContext,
    profile_name: &str,
    table_name: &str,
) -> Result<(), Status> {
    if common::alias::canonical_table_name(table_name) == "price_links" {
        crate::modules::pricing::ensure_conversion_links(db, profile_name).await?;
    }
    Ok(())
}

#[tonic::async_trait]
impl TablesData for TablesDataService {
    type WatchRecordChangesStream = tokio_stream::wrappers::ReceiverStream<Result<RecordChange, Status>>;

    async fn watch_record_changes(
        &self,
        request: Request<WatchRecordChangesRequest>,
    ) -> Result<Response<Self::WatchRecordChangesStream>, Status> {
        super::record_sync::watch(&self.db_pool, request).await.map(Response::new)
    }

    async fn get_data_menu(
        &self,
        request: Request<GetDataMenuRequest>,
    ) -> Result<Response<DataMenuState>, Status> {
        super::data_menu::get(&self.db_pool, request).await.map(Response::new)
    }

    async fn put_data_menu(
        &self,
        request: Request<PutDataMenuRequest>,
    ) -> Result<Response<DataMenuState>, Status> {
        super::data_menu::put(&self.db_pool, request).await.map(Response::new)
    }

    async fn post_table_data(
        &self,
        request: Request<PostTableDataRequest>,
    ) -> Result<Response<PostTableDataResponse>, Status> {
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::INSERT,
        )
        .await?;
        let idempotency_key = require_post_operation(&request, Timestamp::now())?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let written_table = (request.profile_name.clone(), request.table_name.clone());
        let response = post_table_data_idempotent_for_timezone(
            &self.db_pool,
            request,
            actor_id,
            idempotency_key,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn post_converted_table_data(
        &self,
        request: Request<PostConvertedTableDataRequest>,
    ) -> Result<Response<PostTableDataResponse>, Status> {
        let row = request.get_ref().row.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-4c80be225b13")
        })?;
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &row.profile_name,
            &row.table_name,
            action::INSERT,
        )
        .await?;
        let idempotency_key = require_post_operation(&request, Timestamp::now())?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let row = request.row.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-4c80be225b13")
        })?;
        let written_table = (row.profile_name.clone(), row.table_name.clone());
        let response = crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
            &self.db_pool,
            row,
            None,
            actor_id,
            idempotency_key,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn post_accounting_table_data(
        &self,
        request: Request<PostAccountingTableDataRequest>,
    ) -> Result<Response<PostTableDataResponse>, Status> {
        let row = request.get_ref().row.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-4c80be225b13")
        })?;
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &row.profile_name,
            &row.table_name,
            action::INSERT,
        )
        .await?;
        let idempotency_key = require_post_operation(&request, Timestamp::now())?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let row = request.row.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-4c80be225b13")
        })?;
        let written_table = (row.profile_name.clone(), row.table_name.clone());
        let response = crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
            &self.db_pool,
            row,
            None,
            actor_id,
            idempotency_key,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn begin_table_data_import(
        &self,
        request: Request<BeginTableDataImportRequest>,
    ) -> Result<Response<BeginTableDataImportResponse>, Status> {
        let actor_id = request
            .extensions()
            .get::<Claims>()
            .ok_or(crate::i18n::status(
                tonic::Code::Unauthenticated,
                "server-3cef941d4635",
            ))?
            .sub;
        let import_id = crate::tables_data::import::begin(
            &self.db_pool,
            actor_id,
            &request.get_ref().profile_name,
        )
        .await?;
        Ok(Response::new(BeginTableDataImportResponse {
            import_id: import_id.to_string(),
        }))
    }

    async fn stage_table_data_import(
        &self,
        request: Request<StageTableDataImportRequest>,
    ) -> Result<Response<StageTableDataImportResponse>, Status> {
        let actor_id = request
            .extensions()
            .get::<Claims>()
            .ok_or(crate::i18n::status(
                tonic::Code::Unauthenticated,
                "server-3cef941d4635",
            ))?
            .sub;
        let import_id = parse_import_id(&request.get_ref().import_id)?;
        let profile_name =
            crate::tables_data::import::profile_for_actor(&self.db_pool, import_id, actor_id)
                .await?;
        authorize_table_action(
            &self.db_pool,
            &request,
            &profile_name,
            &request.get_ref().table_name,
            action::IMPORT,
        )
        .await?;
        let request = request.into_inner();
        let (staged_rows, total_staged_rows) = crate::tables_data::import::stage(
            &self.db_pool,
            import_id,
            actor_id,
            &request.table_name,
            request.expected_table_revision,
            request.rows,
        )
        .await?;
        Ok(Response::new(StageTableDataImportResponse {
            staged_rows,
            total_staged_rows,
        }))
    }

    async fn commit_table_data_import(
        &self,
        request: Request<CommitTableDataImportRequest>,
    ) -> Result<Response<CommitTableDataImportResponse>, Status> {
        let actor_id = request
            .extensions()
            .get::<Claims>()
            .ok_or(crate::i18n::status(
                tonic::Code::Unauthenticated,
                "server-3cef941d4635",
            ))?
            .sub;
        let import_id = parse_import_id(&request.get_ref().import_id)?;
        let (profile_name, tables, committed_rows) =
            crate::tables_data::import::staged_tables_for_actor(&self.db_pool, import_id, actor_id)
                .await?;
        if tables.is_empty() && committed_rows.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2a721fbefb6f",
            ));
        }
        for table_name in &tables {
            authorize_table_action(
                &self.db_pool,
                &request,
                &profile_name,
                table_name,
                action::IMPORT,
            )
            .await?;
        }
        // Matching a link by a column of the linked table reads that table,
        // so the commit is told which linked tables this role may read.
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut readable_targets = HashSet::new();
        for table_name in &tables {
            let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
                &*self.db_pool,
                &profile_name,
                table_name,
            )
            .await?;
            readable_targets.extend(
                readable_link_targets(&self.db_pool, &role, resolved.table_definition_id).await?,
            );
        }
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let response = crate::tables_data::import::commit(
            &self.db_pool,
            import_id,
            actor_id,
            &tables,
            &readable_targets,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        for table in &tables {
            ensure_pricing_conversion_links(&self.db_pool, &profile_name, table).await?;
        }
        Ok(Response::new(response))
    }

    async fn abort_table_data_import(
        &self,
        request: Request<AbortTableDataImportRequest>,
    ) -> Result<Response<AbortTableDataImportResponse>, Status> {
        let actor_id = request
            .extensions()
            .get::<Claims>()
            .ok_or(crate::i18n::status(
                tonic::Code::Unauthenticated,
                "server-3cef941d4635",
            ))?
            .sub;
        let import_id = parse_import_id(&request.get_ref().import_id)?;
        let success = crate::tables_data::import::abort(&self.db_pool, import_id, actor_id).await?;
        Ok(Response::new(AbortTableDataImportResponse { success }))
    }

    async fn put_table_data(
        &self,
        request: Request<PutTableDataRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::UPDATE,
        )
        .await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let written_table = (request.profile_name.clone(), request.table_name.clone());
        let response = put_table_data_for_actor_timezone(
            &self.db_pool,
            request,
            actor_id,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn put_converted_table_data(
        &self,
        request: Request<PutConvertedTableDataRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let update = request.get_ref().update.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f474cd7e646b")
        })?;
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &update.profile_name,
            &update.table_name,
            action::UPDATE,
        )
        .await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let update = request.update.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f474cd7e646b")
        })?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
            &self.db_pool,
            update,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            request.confirmed,
            request.expected_affected_profiles,
            None,
            Some(actor_id),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn put_accounting_table_data(
        &self,
        request: Request<PutAccountingTableDataRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let update = request.get_ref().update.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f474cd7e646b")
        })?;
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &update.profile_name,
            &update.table_name,
            action::UPDATE,
        )
        .await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let update = request.update.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-f474cd7e646b")
        })?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
            &self.db_pool,
            update,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            request.confirmed,
            request.expected_affected_profiles,
            None,
            Some(actor_id),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn preview_owner_move(
        &self,
        request: Request<PutTableDataConfirmedRequest>,
    ) -> Result<Response<OwnerMovePreview>, Status> {
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let (_, preview) = super::operations::owner_move::run(
            &self.db_pool, &self.indexer_tx,
            input.update.ok_or_else(super::operations::owner_move::stale)?, actor,
            &preferences.timezone, Some(&preferences.phone_country), true,
            &input.expected_affected_profiles, None,
            input.owner_move.ok_or_else(super::operations::owner_move::stale)?, false,
        ).await?;
        Ok(Response::new(preview))
    }

    async fn put_table_data_confirmed(
        &self,
        request: Request<PutTableDataConfirmedRequest>,
    ) -> Result<Response<PutTableDataResponse>, Status> {
        let update = request.get_ref().update.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-b1aac18444bd")
        })?;
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &update.profile_name,
            &update.table_name,
            action::UPDATE,
        )
        .await?;
        if request.get_ref().owner_move.is_some() {
            authorize_table_action(
                &self.db_pool, &request, &update.profile_name, &update.table_name, action::READ,
            ).await?;
        }
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let update = request.update.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-b1aac18444bd")
        })?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = super::operations::put_table_data::put_table_data_attempt(
            &self.db_pool, update, &self.indexer_tx, &preferences.timezone,
            Some(&preferences.phone_country), true, &request.expected_affected_profiles,
            None, Some(actor_id), super::operations::computed_value::ComputedValues::Supplied,
            request.owner_move,
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
    }

    async fn get_table_update_impact(
        &self,
        request: Request<TableUpdateImpactRequest>,
    ) -> Result<Response<TableUpdateImpactResponse>, Status> {
        authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::UPDATE,
        )
        .await?;
        Ok(Response::new(
            table_update_impact(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn save_row_version(
        &self,
        request: Request<SaveRowVersionRequest>,
    ) -> Result<Response<SaveRowVersionResponse>, Status> {
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::UPDATE,
        )
        .await?;
        let saved =
            row_versioning::save_row_version(&self.db_pool, request.into_inner(), actor_id).await?;
        Ok(Response::new(SaveRowVersionResponse {
            success: true,
            saved_version: saved.saved_version,
            saved_at: saved.saved_at.to_string(),
            affected_profiles: saved.affected_profiles,
            current_version: saved.current_version,
            row_revision: saved.row_revision,
        }))
    }

    async fn get_record_status(
        &self,
        request: Request<common::proto::kompress::tables_data::GetTableDataRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RecordStatus>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let args = request.into_inner();
        require_positive_row_id(args.id)?;
        super::record_status::get_record_status(&self.db_pool, &role, args).await.map(Response::new)
    }

    async fn list_retired_records(
        &self,
        request: Request<common::proto::kompress::tables_data::RetiredRecordsRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RetiredRecords>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let args = request.into_inner();
        super::record_status::list_retired_records(&self.db_pool, &role, args).await.map(Response::new)
    }

    async fn freeze_row(
        &self,
        request: Request<RowLifecycleActionRequest>,
    ) -> Result<Response<RowLifecycleActionResponse>, Status> {
        let actor_id = self.authorize_lifecycle_action(&request).await?;
        let args = request.into_inner();
        let outcome = freeze_row(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            args.id,
            args.expected_revision,
            Some(actor_id),
            &args.reason,
        )
        .await?;
        Ok(Response::new(outcome.into()))
    }

    async fn unfreeze_row(
        &self,
        request: Request<RowLifecycleActionRequest>,
    ) -> Result<Response<RowLifecycleActionResponse>, Status> {
        let actor_id = self.authorize_lifecycle_action(&request).await?;
        let args = request.into_inner();
        let outcome = unfreeze_row(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            args.id,
            args.expected_revision,
            Some(actor_id),
            &args.reason,
        )
        .await?;
        Ok(Response::new(outcome.into()))
    }

    async fn seal_row(
        &self,
        request: Request<RowLifecycleActionRequest>,
    ) -> Result<Response<RowLifecycleActionResponse>, Status> {
        let actor_id = self.authorize_lifecycle_action(&request).await?;
        let args = request.into_inner();
        let outcome = seal_row(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            args.id,
            args.expected_revision,
            Some(actor_id),
            &args.reason,
        )
        .await?;
        Ok(Response::new(outcome.into()))
    }

    async fn retire_row(
        &self,
        request: Request<RowLifecycleActionRequest>,
    ) -> Result<Response<RowLifecycleActionResponse>, Status> {
        let actor_id = self.authorize_lifecycle_action(&request).await?;
        let args = request.into_inner();
        let outcome = retire_row(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            args.id,
            args.expected_revision,
            Some(actor_id),
            &args.reason,
            &self.indexer_tx,
        )
        .await?;
        Ok(Response::new(outcome.into()))
    }

    async fn unretire_row(
        &self,
        request: Request<RowLifecycleActionRequest>,
    ) -> Result<Response<RowLifecycleActionResponse>, Status> {
        let actor_id = self.authorize_lifecycle_action(&request).await?;
        let args = request.into_inner();
        let outcome = unretire_row(
            &self.db_pool,
            &args.profile_name,
            &args.table_name,
            args.id,
            args.expected_revision,
            Some(actor_id),
            &args.reason,
            &self.indexer_tx,
        )
        .await?;
        Ok(Response::new(outcome.into()))
    }

    async fn list_ledger_sources(
        &self,
        request: Request<LedgerSourcesRequest>,
    ) -> Result<Response<LedgerSourcesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let rows = super::operations::ledger_correction::list(
            &self.db_pool, &role, request.into_inner(),
        ).await?;
        Ok(Response::new(rows))
    }

    async fn preview_ledger_correction(
        &self,
        request: Request<LedgerCorrectionRequest>,
    ) -> Result<Response<LedgerCorrectionResponse>, Status> {
        self.run_correction(request, false).await
    }

    async fn apply_ledger_correction(
        &self,
        request: Request<LedgerCorrectionRequest>,
    ) -> Result<Response<LedgerCorrectionResponse>, Status> {
        self.run_correction(request, true).await
    }

    async fn preview_record_duplicate(
        &self,
        request: Request<RecordDuplicateRequest>,
    ) -> Result<Response<RecordDuplicateResponse>, Status> {
        self.run_duplicate(request, None).await
    }

    async fn duplicate_record(
        &self,
        request: Request<RecordDuplicateRequest>,
    ) -> Result<Response<RecordDuplicateResponse>, Status> {
        let key = require_post_operation(&request, Timestamp::now())?;
        self.run_duplicate(request, Some(key)).await
    }

    async fn preview_lookup_restore(
        &self,
        request: Request<LookupRestoreRequest>,
    ) -> Result<Response<LookupRestoreResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let response = crate::tables_data::preview_lookup_restore(
            &self.db_pool, request.into_inner(), actor, Some(&role),
        ).await?;
        Ok(Response::new(response))
    }

    async fn restore_lookups(
        &self,
        request: Request<LookupRestoreRequest>,
    ) -> Result<Response<LookupRestoreResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let response = crate::tables_data::restore_lookups(
            &self.db_pool, request.into_inner(), actor, Some(&role), &self.indexer_tx,
        ).await?;
        Ok(Response::new(response))
    }

    async fn list_deletion_blockers(
        &self,
        request: Request<common::proto::kompress::tables_data::DeletionBlockersRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::DeletionBlockers>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let args = request.into_inner();
        require_positive_row_id(args.id)?;
        super::deletion_blockers::list_deletion_blockers(&self.db_pool, &role, args).await.map(Response::new)
    }

    async fn list_row_audit_events(
        &self,
        request: Request<ListRowAuditEventsRequest>,
    ) -> Result<Response<ListAuditEventsResponse>, Status> {
        let args = request.get_ref();
        require_positive_row_id(args.id)?;
        let _read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        authorize_table_action(
            &self.db_pool,
            &request,
            &args.profile_name,
            &args.table_name,
            action::READ,
        )
        .await?;
        let mut conn = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        require_data_scope(&mut *conn, &args.profile_name).await?;
        let table = resolve_visible_table(&mut *conn, &args.profile_name, &args.table_name).await?;
        let events = list_row_audit_events_limited(
            &mut conn,
            table.schema_id,
            table.table_definition_id,
            args.id,
            args.limit,
        )
        .await?;
        Ok(Response::new(ListAuditEventsResponse {
            events: events.into_iter().map(RowAuditEvent::from).collect(),
        }))
    }

    async fn get_ledger_position(
        &self,
        request: Request<common::proto::kompress::tables_data::LedgerPositionRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::LedgerPosition>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let args = request.into_inner();
        super::ledger_position::get_ledger_position(&self.db_pool, &role, args).await.map(Response::new)
    }

    async fn list_schema_audit_events(
        &self,
        request: Request<ListSchemaAuditEventsRequest>,
    ) -> Result<Response<ListAuditEventsResponse>, Status> {
        let args = request.get_ref();
        let profile = validate_profile_scope(&args.profile_name)?;
        if is_reserved_schema(&profile) || profile == GLOBAL_SCHEMA_NAME {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d00d91ff597c",
            ));
        }
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let may_manage_profile = rbac::may_manage_area(&role, rbac::area::PROFILE)?;
        let may_read_table_events =
            may_manage_profile || rbac::may_read_any_in_profile(&role, &profile)?;
        let may_read_accounting_events = may_manage_profile
            || rbac::authorize_journal_for_role(&role, &profile, action::READ).is_ok();
        if !may_read_table_events && !may_read_accounting_events {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-903a4357eba5"));
        }
        let kind = audit_kind_filter(args.event_kind)?;
        if let Some(requested_kind) = kind {
            let allowed = if requested_kind.is_accounting_event() {
                may_read_accounting_events
            } else {
                may_read_table_events
            };
            if !allowed {
                return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-903a4357eba5"));
            }
        }
        let mut conn = self.db_pool.acquire().await.map_err(crate::error::internal)?;
        let schema_id = require_data_scope(&mut *conn, &profile).await?;
        let events = list_schema_audit_events_limited(
            &mut conn,
            schema_id,
            kind,
            args.limit,
            may_read_table_events,
            may_read_accounting_events,
        )
        .await?;
        Ok(Response::new(ListAuditEventsResponse {
            events: events.into_iter().map(RowAuditEvent::from).collect(),
        }))
    }

    async fn delete_table_data(
        &self,
        request: Request<DeleteTableDataRequest>,
    ) -> Result<Response<DeleteTableDataResponse>, Status> {
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::DELETE,
        )
        .await?;
        let request = request.into_inner();
        let response =
            delete_table_data(&self.db_pool, request, &self.indexer_tx, Some(actor_id)).await?;
        Ok(Response::new(response))
    }

    async fn get_table_data(
        &self,
        request: Request<GetTableDataRequest>,
    ) -> Result<Response<GetTableDataResponse>, Status> {
        read_authorized_table_data(&self.db_pool, request).await
    }

    async fn get_row_history(
        &self,
        request: Request<GetTableDataVersionRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RowHistoryResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let _plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let table = rbac::guard::authorize_table_read_for_role(
            &self.db_pool, &role, &request.get_ref().profile_name, &request.get_ref().table_name,
        ).await?;
        let readable = readable_link_targets(&self.db_pool, &role, table.table_definition_id).await?;
        let history = crate::tables_data::operations::row_history::get(
            &self.db_pool, request.into_inner(), table.table_definition_id, &readable,
        ).await?;
        Ok(Response::new(history))
    }

    async fn preview_copied_fields(
        &self,
        request: Request<CopiedFieldsRequest>,
    ) -> Result<Response<CopiedFieldsResponse>, Status> {
        self.run_copied_fields(request, false).await
    }

    async fn apply_copied_fields(
        &self,
        request: Request<CopiedFieldsRequest>,
    ) -> Result<Response<CopiedFieldsResponse>, Status> {
        self.run_copied_fields(request, true).await
    }

    async fn preview_row_restore(
        &self,
        request: Request<common::proto::kompress::tables_data::RowRestoreRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RowRestoreResponse>, Status> {
        self.restore_version(request, false).await
    }

    async fn restore_row_version(
        &self,
        request: Request<common::proto::kompress::tables_data::RowRestoreRequest>,
    ) -> Result<Response<common::proto::kompress::tables_data::RowRestoreResponse>, Status> {
        self.restore_version(request, true).await
    }

    async fn get_table_data_version(
        &self,
        request: Request<GetTableDataVersionRequest>,
    ) -> Result<Response<GetTableDataResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let readable_link_targets =
            readable_link_targets(&self.db_pool, &role, resolved.table_definition_id).await?;
        let preferences =
            load_user_table_preferences(&self.db_pool, rbac::guard::claims(&request)?.sub).await?;
        crate::catalog::shared::table_resolution::require_data_scope(
            &self.db_pool,
            &request.get_ref().profile_name,
        )
        .await?;
        let request = request.into_inner();
        let mut response = load_table_data_version_with_resolved(
            &self.db_pool,
            &read_plans,
            request.profile_name,
            resolved.clone(),
            request.id,
            request.version,
            &preferences.timezone,
            Some(&readable_link_targets),
        )
        .await?;
        response.owned_children = owned_history::read(
            &self.db_pool, &resolved, request.id, request.version, owned_history::ReadAccess::Role(&role),
        ).await?;
        Ok(Response::new(response))
    }

    async fn resolve_row_currency(
        &self,
        request: Request<ResolveRowCurrencyRequest>,
    ) -> Result<Response<ResolveRowCurrencyResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let request = request.into_inner();
        if let Some(source) = crate::column_types::row_currency::source_for_column(
            &self.db_pool,
            resolved.table_definition_id,
            &request.currency_column,
        ).await? {
            let source_table = crate::column_types::row_currency::linked_table_of(
                &self.db_pool,
                resolved.table_definition_id,
                &source.link_column,
            ).await?;
            let source_name = crate::catalog::repo::tables::qualified_name_by_id(
                &self.db_pool,
                source_table,
            )
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(crate::error::internal)?;
            rbac::guard::authorize_table_read_for_role(
                &self.db_pool, &role, &source_name.schema_name, &source_name.table_name,
            ).await?;
        }

        let link_id = match request.link {
            Some(resolve_row_currency_request::Link::LinkId(id)) => id,
            Some(resolve_row_currency_request::Link::AccountNumber(number)) => {
                crate::modules::accounting::resolve_external_account_id(
                    &self.db_pool,
                    &request.profile_name,
                    &number,
                )
                .await?
            }
            None => return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-a150ba0373a0")),
        };
        let currency = crate::column_types::row_currency::resolve_for_link(
            &self.db_pool,
            resolved.table_definition_id,
            &request.currency_column,
            link_id,
        )
        .await?;
        Ok(Response::new(ResolveRowCurrencyResponse {
            currency: currency
                .map_or_else(String::new, |currency| currency.iso_alpha_code.to_string()),
        }))
    }

    async fn get_table_data_count(
        &self,
        request: Request<GetTableDataCountRequest>,
    ) -> Result<Response<CountResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let _read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        crate::catalog::shared::table_resolution::require_data_scope(
            &self.db_pool,
            &request.get_ref().profile_name,
        )
        .await?;
        let response = get_table_data_count_with_resolved(&self.db_pool, &resolved).await?;
        Ok(Response::new(response))
    }

    async fn get_last_table_data(
        &self,
        request: Request<GetLastTableDataRequest>,
    ) -> Result<Response<GetLastTableDataResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let readable_link_targets =
            readable_link_targets(&self.db_pool, &role, resolved.table_definition_id).await?;
        let preferences =
            load_user_table_preferences(&self.db_pool, rbac::guard::claims(&request)?.sub).await?;
        common::proto::kompress::tables_data::RowNavigationMode::try_from(
            request.get_ref().navigation_mode,
        )
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c9f3fe2bed27"))?;
        crate::catalog::shared::table_resolution::require_data_scope(
            &self.db_pool,
            &request.get_ref().profile_name,
        )
        .await?;
        let response = get_last_table_data_with_resolved(
            &self.db_pool,
            &read_plans,
            resolved,
            request.into_inner(),
            &preferences.timezone,
            Some(&readable_link_targets),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn get_adjacent_table_data(
        &self,
        request: Request<GetAdjacentTableDataRequest>,
    ) -> Result<Response<GetAdjacentTableDataResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let readable_link_targets =
            readable_link_targets(&self.db_pool, &role, resolved.table_definition_id).await?;
        let preferences =
            load_user_table_preferences(&self.db_pool, rbac::guard::claims(&request)?.sub).await?;
        crate::tables_data::operations::get_last_table_data::validate_adjacent_request(
            request.get_ref(),
        )?;
        crate::catalog::shared::table_resolution::require_data_scope(
            &self.db_pool,
            &request.get_ref().profile_name,
        )
        .await?;
        let response = get_adjacent_table_data_with_resolved(
            &self.db_pool,
            &read_plans,
            resolved,
            request.into_inner(),
            &preferences.timezone,
            Some(&readable_link_targets),
        )
        .await?;
        Ok(Response::new(response))
    }

    async fn get_table_data_by_position(
        &self,
        request: Request<GetTableDataByPositionRequest>,
    ) -> Result<Response<GetTableDataResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let resolved = rbac::guard::authorize_table_read_for_role(
            &self.db_pool,
            &role,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
        )
        .await?;
        let readable_link_targets =
            readable_link_targets(&self.db_pool, &role, resolved.table_definition_id).await?;
        let preferences =
            load_user_table_preferences(&self.db_pool, rbac::guard::claims(&request)?.sub).await?;
        crate::tables_data::operations::get_table_data_by_position::validate_position_request(
            request.get_ref(),
        )?;
        crate::catalog::shared::table_resolution::require_data_scope(
            &self.db_pool,
            &request.get_ref().profile_name,
        )
        .await?;
        let request = request.into_inner();
        let response = get_table_data_by_position_with_resolved(
            &self.db_pool,
            &read_plans,
            resolved,
            request,
            &preferences.timezone,
            Some(&readable_link_targets),
        )
        .await?;
        Ok(Response::new(response))
    }
}

fn parse_import_id(value: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(value)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-73baedf5d9b6"))
}

#[cfg(test)]
mod tests {
    use super::require_post_operation;
    use tonic::{Code, Request};
    use uuid::Uuid;

    #[test]
    fn post_operation_requires_valid_metadata_and_acceptable_age() {
        let now = "2026-07-30T12:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let missing = require_post_operation(&Request::new(()), now)
            .expect_err("missing operation metadata should be rejected");
        assert_eq!(missing.code(), Code::InvalidArgument);

        let mut invalid_request = Request::new(());
        invalid_request
            .metadata_mut()
            .insert("idempotency-key", "not-a-uuid".parse().unwrap());
        let invalid = require_post_operation(&invalid_request, now)
            .expect_err("invalid idempotency key should be rejected");
        assert_eq!(invalid.code(), Code::InvalidArgument);

        let expected = Uuid::new_v4();
        let mut valid_request = Request::new(());
        valid_request
            .metadata_mut()
            .insert("idempotency-key", expected.to_string().parse().unwrap());
        valid_request.metadata_mut().insert(
            "operation-created-at",
            "2026-07-30T11:30:00Z".parse().unwrap(),
        );
        assert_eq!(
            require_post_operation(&valid_request, now).unwrap(),
            expected
        );
    }

    #[test]
    fn post_operation_timestamp_variation_does_not_change_request_identity() {
        let now = "2026-07-30T12:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let key = Uuid::new_v4();
        let mut first_attempt = Request::new(());
        first_attempt
            .metadata_mut()
            .insert("idempotency-key", key.to_string().parse().unwrap());
        first_attempt.metadata_mut().insert(
            "operation-created-at",
            "2026-07-30T11:30:00Z".parse().unwrap(),
        );
        let mut retry = Request::new(());
        retry
            .metadata_mut()
            .insert("idempotency-key", key.to_string().parse().unwrap());
        retry.metadata_mut().insert(
            "operation-created-at",
            "2026-07-30T11:31:00Z".parse().unwrap(),
        );

        assert_eq!(require_post_operation(&first_attempt, now).unwrap(), key);
        assert_eq!(require_post_operation(&retry, now).unwrap(), key);
    }

    #[test]
    fn post_operation_rejects_stale_and_far_future_timestamps() {
        let now = "2026-07-30T12:00:00Z".parse::<jiff::Timestamp>().unwrap();
        let key = Uuid::new_v4().to_string();

        let mut stale_request = Request::new(());
        stale_request
            .metadata_mut()
            .insert("idempotency-key", key.parse().unwrap());
        stale_request.metadata_mut().insert(
            "operation-created-at",
            "2026-07-29T11:59:59Z".parse().unwrap(),
        );
        let stale = require_post_operation(&stale_request, now)
            .expect_err("operation older than 24 hours should be rejected");
        assert_eq!(stale.code(), Code::FailedPrecondition);

        let mut future_request = Request::new(());
        future_request.metadata_mut().insert(
            "idempotency-key",
            Uuid::new_v4().to_string().parse().unwrap(),
        );
        future_request.metadata_mut().insert(
            "operation-created-at",
            "2026-07-30T13:00:01Z".parse().unwrap(),
        );
        let future = require_post_operation(&future_request, now)
            .expect_err("operation more than one hour in the future should be rejected");
        assert_eq!(future.code(), Code::FailedPrecondition);
    }
}
