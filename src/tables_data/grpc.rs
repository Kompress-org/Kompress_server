use crate::db::DatabaseContext;
// src/tables_data/grpc.rs

use crate::search::IndexCommand;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

use crate::auth::jwt::Claims;
use crate::auth::rbac::{self, action};
use crate::column_types::phone_number::validate_phone_country;
use crate::column_types::temporal::validate_timezone;
use crate::tables_data::operations::get_last_table_data::{
    get_adjacent_table_data_with_resolved, get_last_table_data_with_resolved,
};
use crate::tables_data::operations::get_table_data::load_table_data_version_with_resolved;
use crate::tables_data::operations::get_table_data_by_position::get_table_data_by_position_with_resolved;
use crate::tables_data::operations::get_table_data_count::get_table_data_count_with_resolved;
use crate::tables_data::operations::{
    archive_table_data, delete_table_data, post_table_data_idempotent_for_timezone,
    put_table_data_confirmed_for_actor_timezone, put_table_data_for_actor_timezone,
    table_update_impact,
};
use common::proto::komp_ac::common::CountResponse;
use common::proto::komp_ac::tables_data::tables_data_server::TablesData;
use common::proto::komp_ac::tables_data::{resolve_row_currency_request, ResolveRowCurrencyRequest, ResolveRowCurrencyResponse};
use common::proto::komp_ac::tables_data::{
    AbortTableDataImportRequest, AbortTableDataImportResponse, ArchiveTableDataRequest,
    ArchiveTableDataResponse, BeginTableDataImportRequest, BeginTableDataImportResponse,
    CommitTableDataImportRequest, CommitTableDataImportResponse, DeleteTableDataRequest,
    DeleteTableDataResponse, GetAdjacentTableDataRequest, GetAdjacentTableDataResponse,
    GetLastTableDataRequest, GetLastTableDataResponse, GetTableDataByPositionRequest,
    GetTableDataCountRequest, GetTableDataRequest, GetTableDataResponse,
    GetTableDataVersionRequest, PostAccountingTableDataRequest, PostConvertedTableDataRequest, PostTableDataRequest, PutConvertedTableDataRequest,
    PostTableDataResponse, PutAccountingTableDataRequest, PutTableDataConfirmedRequest,
    PutTableDataRequest, PutTableDataResponse, StageTableDataImportRequest,
    StageTableDataImportResponse, TableUpdateImpactRequest, TableUpdateImpactResponse,
};
use jiff::{SignedDuration, Timestamp};
use sqlx::Row;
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

async fn readable_link_targets(
    db_pool: &DatabaseContext,
    role: &str,
    source_table_id: i64,
) -> Result<HashSet<i64>, Status> {
    let targets = sqlx::query(
        r#"SELECT DISTINCT target.id AS target_table_id
           FROM table_definition_links link
           JOIN table_definitions target ON target.id = link.linked_table_id
           WHERE link.source_table_id = $1"#,
    )
    .bind(source_table_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Linked table lookup failed: {error}")))?;
    let mut readable = HashSet::new();
    for target in targets {
        let target_table_id: i64 = target
            .try_get("target_table_id")
            .map_err(|error| crate::error::internal(format!("Linked table id invalid: {error}")))?;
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
    let preferences = sqlx::query_as::<_, (String, String)>(
        "SELECT timezone, phone_country FROM users WHERE id = $1",
    )
    .bind(user_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load user preferences: {}", error)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-eef4a543bd2b"))?;
    validate_timezone(&preferences.0).map_err(|error| {
        crate::error::internal(format!(
            "Stored user timezone is invalid: {}",
            error.message()
        ))
    })?;
    validate_phone_country(&preferences.1).map_err(|error| {
        crate::error::internal(format!(
            "Stored user phone country is invalid: {}",
            error.message()
        ))
    })?;
    Ok(UserTablePreferences {
        timezone: preferences.0,
        phone_country: preferences.1,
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
        let selection = request.conversion_options.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-626549e9da69")
        })?;
        let options = crate::capabilities::for_profile(&self.db_pool, &row.profile_name)
            .await?
            .row_options(&crate::capabilities::RowOptionsRequest::Conversion(
                selection,
            ))?;
        let written_table = (row.profile_name.clone(), row.table_name.clone());
        let response = crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
            &self.db_pool,
            row,
            Some(options),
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
        let selection = request.conversion_options.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-626549e9da69")
        })?;
        let options = crate::capabilities::for_profile(&self.db_pool, &row.profile_name)
            .await?
            .row_options(&crate::capabilities::RowOptionsRequest::Accounting(
                selection,
            ))?;
        let written_table = (row.profile_name.clone(), row.table_name.clone());
        let response = crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone(
            &self.db_pool,
            row,
            Some(options),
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
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let response = crate::tables_data::import::commit(
            &self.db_pool,
            import_id,
            actor_id,
            &tables,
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
        let selection = request.conversion_options.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-626549e9da69")
        })?;
        let options = crate::capabilities::for_profile(&self.db_pool, &update.profile_name)
            .await?
            .row_options(&crate::capabilities::RowOptionsRequest::Conversion(
                selection,
            ))?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
            &self.db_pool,
            update,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            request.confirmed,
            request.expected_affected_profiles,
            Some(options),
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
        let selection = request.conversion_options.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-626549e9da69")
        })?;
        let options = crate::capabilities::for_profile(&self.db_pool, &update.profile_name)
            .await?
            .row_options(&crate::capabilities::RowOptionsRequest::Accounting(
                selection,
            ))?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone(
            &self.db_pool,
            update,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            request.confirmed,
            request.expected_affected_profiles,
            Some(options),
            Some(actor_id),
        )
        .await?;
        ensure_pricing_conversion_links(&self.db_pool, &written_table.0, &written_table.1).await?;
        Ok(Response::new(response))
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
        let preferences = load_user_table_preferences(&self.db_pool, actor_id).await?;
        let request = request.into_inner();
        let update = request.update.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-b1aac18444bd")
        })?;
        let written_table = (update.profile_name.clone(), update.table_name.clone());
        let response = put_table_data_confirmed_for_actor_timezone(
            &self.db_pool,
            update,
            actor_id,
            &self.indexer_tx,
            &preferences.timezone,
            Some(&preferences.phone_country),
            request.expected_affected_profiles,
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

    async fn archive_table_data(
        &self,
        request: Request<ArchiveTableDataRequest>,
    ) -> Result<Response<ArchiveTableDataResponse>, Status> {
        let actor_id = authorize_table_action(
            &self.db_pool,
            &request,
            &request.get_ref().profile_name,
            &request.get_ref().table_name,
            action::UPDATE,
        )
        .await?;
        Ok(Response::new(
            archive_table_data(&self.db_pool, request.into_inner(), actor_id).await?,
        ))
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
        let response = load_table_data_version_with_resolved(
            &self.db_pool,
            &read_plans,
            request.profile_name,
            resolved,
            request.id,
            request.version,
            &preferences.timezone,
            Some(&readable_link_targets),
        )
        .await?;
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
            let (profile, table) = sqlx::query_as::<_, (String, String)>(
                "SELECT profile.name, definition.table_name FROM table_definitions definition
                 JOIN schemas profile ON profile.id = definition.schema_id WHERE definition.id = $1",
            )
            .bind(source_table)
            .fetch_one(&self.db_pool)
            .await
            .map_err(crate::error::internal)?;
            rbac::guard::authorize_table_read_for_role(
                &self.db_pool, &role, &profile, &table,
            ).await?;
        }

        let link_id = match request.link {
            Some(resolve_row_currency_request::Link::LinkId(id)) => id,
            Some(resolve_row_currency_request::Link::AccountPath(path)) => {
                crate::modules::accounting::resolve_external_account_id(
                    &self.db_pool,
                    &request.profile_name,
                    &path,
                )
                .await?
            }
            None => return Err(Status::invalid_argument("A link is required")),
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
        common::proto::komp_ac::tables_data::RowNavigationMode::try_from(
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
