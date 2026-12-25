use crate::db::DatabaseContext;
// src/tables_data/operations/get_table_data_by_position.rs
use common::proto::kompress::tables_data::{
    GetTableDataByPositionRequest, GetTableDataResponse, RowNavigation, RowNavigationMode,
};
use std::collections::HashSet;
use tonic::Status;

pub async fn get_table_data_by_position(
    db_pool: &DatabaseContext,
    request: GetTableDataByPositionRequest,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_by_position_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_table_data_by_position_for_timezone(
    db_pool: &DatabaseContext,
    request: GetTableDataByPositionRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_by_position_for_timezone_with_link_access(db_pool, request, user_timezone, None)
        .await
}

pub async fn get_table_data_by_position_for_timezone_with_link_access(
    db_pool: &DatabaseContext,
    request: GetTableDataByPositionRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    validate_position_request(&request)?;
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name)
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    get_table_data_by_position_with_resolved(
        db_pool,
        &read_plans,
        resolved,
        request,
        user_timezone,
        readable_link_targets,
    )
    .await
}

pub(crate) fn validate_position_request(
    request: &GetTableDataByPositionRequest,
) -> Result<RowNavigationMode, Status> {
    let navigation_mode = RowNavigationMode::try_from(request.navigation_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c9f3fe2bed27"))?;
    let requested_position = request.position;
    let requested_id = request.record_id;
    if (requested_position > 0) == (requested_id > 0) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-76ac6fcfa0cc",
        ));
    }
    if requested_position > 0 && navigation_mode != RowNavigationMode::Position {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f4f58e873a67",
        ));
    }
    Ok(navigation_mode)
}

pub(crate) async fn get_table_data_by_position_with_resolved(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    resolved: crate::catalog::shared::table_resolution::ResolvedTable,
    request: GetTableDataByPositionRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let navigation_mode = validate_position_request(&request)?;
    let requested_position = request.position;
    let requested_id = request.record_id;
    let profile_name = request.profile_name;

    let source = read_plans
        .load_navigation(resolved.table_definition_id, || {
            crate::tables_data::navigation_index::NavigationSource::load(db_pool, &resolved)
        })
        .await?;

    if requested_position > 0 {
        let position = u64::try_from(requested_position).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-3519b9f4b88f")
        })?;
        let (id, total) =
            crate::tables_data::navigation_index::id_at_position(db_pool, &source, position)
                .await?;
        let mut row = super::get_table_data::load_table_data_version_with_resolved(
            db_pool,
            read_plans,
            profile_name,
            resolved,
            id,
            0,
            user_timezone,
            readable_link_targets,
        )
        .await?;
        row.navigation = Some(RowNavigation {
            mode: navigation_mode as i32,
            current: position,
            total,
        });
        return Ok(row);
    }

    let nav_future = async {
        match navigation_mode {
            RowNavigationMode::Id => {
                let current = u64::try_from(requested_id).map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-acc8e63d05d5")
                })?;
                let (last_id, _) =
                    crate::tables_data::navigation_index::last_id_and_total(db_pool, &source)
                        .await?;
                let total = u64::try_from(last_id.unwrap_or(0))
                    .map_err(|_| crate::error::internal("Last visible id is negative"))?;
                Ok::<_, Status>((current, total))
            }
            RowNavigationMode::Position => {
                crate::tables_data::navigation_index::position_of_id(
                    db_pool,
                    &source,
                    requested_id,
                )
                .await
            }
        }
    };
    let row_future = super::get_table_data::load_table_data_version_with_resolved(
        db_pool,
        read_plans,
        profile_name,
        resolved,
        requested_id,
        0,
        user_timezone,
        readable_link_targets,
    );
    let (nav, row) = tokio::join!(nav_future, row_future);
    let (current, total) = nav?;
    let mut row = row?;
    row.navigation = Some(RowNavigation {
        mode: navigation_mode as i32,
        current,
        total,
    });
    Ok(row)
}
