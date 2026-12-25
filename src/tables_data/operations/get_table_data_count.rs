// src/tables_data/operations/get_table_data_count.rs
use common::proto::kompress::common::CountResponse;
use common::proto::kompress::tables_data::GetTableDataCountRequest;
use sqlx::PgPool;
use tonic::Status;

pub async fn get_table_data_count(
    db_pool: &PgPool,
    request: GetTableDataCountRequest,
) -> Result<CountResponse, Status> {
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &request.profile_name)
        .await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &request.profile_name,
        &request.table_name,
    )
    .await?;

    get_table_data_count_with_resolved(db_pool, None, &resolved).await
}

pub(crate) async fn get_table_data_count_with_resolved(
    db_pool: &PgPool,
    read_plans: Option<&crate::catalog::shared::read_plan_cache::ReadPlans>,
    resolved: &crate::catalog::shared::table_resolution::ResolvedTable,
) -> Result<CountResponse, Status> {
    let source = match read_plans {
        Some(plans) => {
            plans
                .load_navigation(resolved.table_definition_id, || {
                    crate::tables_data::navigation_index::NavigationSource::load(db_pool, resolved)
                })
                .await?
        }
        None => std::sync::Arc::new(
            crate::tables_data::navigation_index::NavigationSource::load(db_pool, resolved).await?,
        ),
    };
    let physical_table_exists = sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
        .bind(source.physical_relation())
        .fetch_one(db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Physical table lookup failed: {error}"))
        })?;
    if !physical_table_exists {
        return Err(crate::error::internal(format!(
            "Physical table '{}.{}' is missing",
            resolved.schema_name, resolved.table_name
        )));
    }

    let count = crate::tables_data::navigation_index::visible_total(db_pool, &source).await?;
    Ok(CountResponse {
        count: i64::try_from(count)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-3b2b87a472ee"))?,
    })
}
