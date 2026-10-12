use crate::db::DatabaseContext;
use common::proto::komp_ac::tables_data::{
    GetAdjacentTableDataRequest, GetAdjacentTableDataResponse, GetLastTableDataRequest,
    GetLastTableDataResponse, RowIdDirection, RowNavigation, RowNavigationMode,
};
use std::collections::HashSet;
use tonic::Status;

pub async fn get_last_table_data(
    db_pool: &DatabaseContext,
    request: GetLastTableDataRequest,
) -> Result<GetLastTableDataResponse, Status> {
    get_last_table_data_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_last_table_data_for_timezone(
    db_pool: &DatabaseContext,
    request: GetLastTableDataRequest,
    user_timezone: &str,
) -> Result<GetLastTableDataResponse, Status> {
    get_last_table_data_for_timezone_with_link_access(db_pool, request, user_timezone, None).await
}

pub async fn get_last_table_data_for_timezone_with_link_access(
    db_pool: &DatabaseContext,
    request: GetLastTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetLastTableDataResponse, Status> {
    RowNavigationMode::try_from(request.navigation_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c9f3fe2bed27"))?;
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name)
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    get_last_table_data_with_resolved(
        db_pool,
        &read_plans,
        resolved,
        request,
        user_timezone,
        readable_link_targets,
    )
    .await
}

pub(crate) async fn get_last_table_data_with_resolved(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    resolved: crate::catalog::shared::table_resolution::ResolvedTable,
    request: GetLastTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetLastTableDataResponse, Status> {
    let navigation_mode = RowNavigationMode::try_from(request.navigation_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c9f3fe2bed27"))?;

    let profile_name = request.profile_name;
    let qualified_table =
        crate::catalog::shared::table_source::load(db_pool, resolved.table_definition_id)
            .await?
            .read_sql();

    let (last_id, visible_count) = crate::tables_data::navigation_index::last_id_and_total(
        db_pool,
        &qualified_table,
        resolved.table_definition_id,
    )
    .await?;

    let navigation = match last_id {
        Some(id) => RowNavigation {
            mode: navigation_mode as i32,
            current: u64::try_from(match navigation_mode {
                RowNavigationMode::Id => id,
                RowNavigationMode::Position => i64::try_from(visible_count)
                    .map_err(|_| crate::error::internal("Visible row count is too large"))?,
            })
            .map_err(|_| crate::error::internal("Navigation current value is negative"))?,
            total: match navigation_mode {
                RowNavigationMode::Id => u64::try_from(id)
                    .map_err(|_| crate::error::internal("Last visible id is negative"))?,
                RowNavigationMode::Position => visible_count,
            },
        },
        None => RowNavigation {
            mode: navigation_mode as i32,
            current: 1,
            total: 0,
        },
    };
    let row = match last_id {
        Some(id) => {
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
            row.navigation = Some(navigation.clone());
            Some(row)
        }
        None => None,
    };

    Ok(GetLastTableDataResponse {
        last_id: last_id.unwrap_or(0),
        row,
        navigation: Some(navigation),
    })
}

pub async fn get_adjacent_table_data_for_timezone_with_link_access(
    db_pool: &DatabaseContext,
    request: GetAdjacentTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetAdjacentTableDataResponse, Status> {
    validate_adjacent_request(&request)?;
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name)
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;
    get_adjacent_table_data_with_resolved(
        db_pool,
        &read_plans,
        resolved,
        request,
        user_timezone,
        readable_link_targets,
    )
    .await
}

pub(crate) fn validate_adjacent_request(
    request: &GetAdjacentTableDataRequest,
) -> Result<RowIdDirection, Status> {
    let direction = RowIdDirection::try_from(request.direction)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-160b2737616b"))?;
    if request.anchor_id < 0 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-315295ff1106",
        ));
    }
    Ok(direction)
}

pub(crate) async fn get_adjacent_table_data_with_resolved(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    resolved: crate::catalog::shared::table_resolution::ResolvedTable,
    request: GetAdjacentTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetAdjacentTableDataResponse, Status> {
    let direction = validate_adjacent_request(&request)?;

    let profile_name = request.profile_name;
    let qualified_table =
        crate::catalog::shared::table_source::load(db_pool, resolved.table_definition_id)
            .await?
            .read_sql();
    let navigation_mode = RowNavigationMode::try_from(request.navigation_mode)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-c9f3fe2bed27"))?;
    let next = direction == RowIdDirection::Next;
    let (adjacent_id, last_id, visible_count) =
        crate::tables_data::navigation_index::adjacent_id_and_total(
            db_pool,
            &qualified_table,
            resolved.table_definition_id,
            request.anchor_id,
            next,
        )
        .await?;
    let total = match navigation_mode {
        RowNavigationMode::Id => u64::try_from(last_id.unwrap_or(0))
            .map_err(|_| crate::error::internal("Last visible row id is negative"))?,
        RowNavigationMode::Position => visible_count,
    };
    let current = match adjacent_id {
        Some(id) => match navigation_mode {
            RowNavigationMode::Id => u64::try_from(id)
                .map_err(|_| crate::error::internal("Adjacent row id is negative"))?,
            RowNavigationMode::Position if next => request.anchor_position.saturating_add(1),
            RowNavigationMode::Position => request.anchor_position.saturating_sub(1).max(1),
        },
        None if direction == RowIdDirection::Next => total.saturating_add(1).max(1),
        None if navigation_mode == RowNavigationMode::Id => u64::try_from(request.anchor_id.max(1))
            .map_err(|_| crate::error::internal("Navigation anchor is negative"))?,
        None => request.anchor_position.max(1),
    };
    let navigation = RowNavigation {
        mode: navigation_mode as i32,
        current,
        total,
    };
    let row = match adjacent_id {
        Some(id) => {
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
            row.navigation = Some(navigation.clone());
            Some(row)
        }
        None => None,
    };
    Ok(GetAdjacentTableDataResponse {
        row,
        navigation: Some(navigation),
    })
}

pub async fn get_adjacent_table_data(
    db_pool: &DatabaseContext,
    request: GetAdjacentTableDataRequest,
) -> Result<GetAdjacentTableDataResponse, Status> {
    get_adjacent_table_data_for_timezone_with_link_access(db_pool, request, "UTC", None).await
}
