use crate::tables_data::write_transaction;
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::validate_user_profile;
use tonic::Status;

/// Creates a profile independently of user table definitions and returns its schema ID.
/// Copies the current module defaults and provisions their managed structures atomically.
/// An existing profile returns `AlreadyExists` without changing its configuration.
pub async fn create_profile(
    db_pool: &DatabaseContext,
    profile_name: &str,
    accounting_currency: Option<&str>,
) -> Result<i64, Status> {
    write_transaction::retry(|| create_profile_attempt(db_pool, profile_name, accounting_currency)).await
}

async fn create_profile_attempt(
    db_pool: &DatabaseContext,
    profile_name: &str,
    accounting_currency: Option<&str>,
) -> Result<i64, Status> {
    let profile_name = validate_user_profile(profile_name)?;
    let accounting_currency = accounting_currency
        .map(crate::column_types::money::normalize_currency_code)
        .transpose()?;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    let exists = crate::catalog::repo::profiles::exists_by_name(&mut *tx, &profile_name)
        .await
        .map_err(crate::error::internal)?;
    if exists {
        return Err(crate::i18n::status_args(
            tonic::Code::AlreadyExists,
            "server-template-1eecf6fdd08e",
            &[("v0", format!("{}", profile_name))],
        ));
    }
    let schema_id = sqlx::query_scalar!(
        "INSERT INTO schemas (name, accounting_currency) VALUES ($1, $2) RETURNING id",
        &profile_name,
        accounting_currency.as_deref(),
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS \"{profile_name}\"");
    sqlx::query(sqlx::AssertSqlSafe(create_schema_sql))
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    crate::capabilities::runtime::configuration::initialize_profile_selection(
        &mut tx,
        &profile_name,
    )
    .await?;
    crate::capabilities::runtime::configuration::activate_profile(
        &mut tx,
        schema_id,
        &profile_name,
    )
    .await?;
    crate::ledgers::numeric::provision_quantity_ledger_system_table(
        &mut tx,
        schema_id,
        &profile_name,
    )
    .await?;
    crate::search::enqueue_shared_rows_for_new_profile(&mut tx, &profile_name).await?;
    write_transaction::commit_schema(tx, None, schema_change).await?;
    Ok(schema_id)
}
