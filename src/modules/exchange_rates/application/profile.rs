use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{ProfileCopyContext, ProfileCopyPhase};

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::ProfileCreated {
        sqlx::query(
            r#"
            INSERT INTO profile_enabled_rate_sources (schema_id, source_id, enabled_at)
            SELECT $1, source_id, enabled_at
            FROM profile_enabled_rate_sources
            WHERE schema_id = $2
            "#,
        )
        .bind(context.target_schema_id)
        .bind(context.source_schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to copy enabled profile rate sources: {error}"
            ))
        })?;

        sqlx::query(
            r#"
            INSERT INTO profile_foreign_currency_sources
                (schema_id, foreign_currency, source_id, enabled_at)
            SELECT $1, foreign_currency, source_id, enabled_at
            FROM profile_foreign_currency_sources
            WHERE schema_id = $2
            "#,
        )
        .bind(context.target_schema_id)
        .bind(context.source_schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to copy profile currency sources: {error}"))
        })?;

        sqlx::query(
            r#"
            INSERT INTO profile_foreign_currency_source_defaults
                (schema_id, foreign_currency, source_id, selected_at)
            SELECT $1, foreign_currency, source_id, selected_at
            FROM profile_foreign_currency_source_defaults
            WHERE schema_id = $2
            ORDER BY id
            "#,
        )
        .bind(context.target_schema_id)
        .bind(context.source_schema_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to copy profile default rate sources: {error}"
            ))
        })?;
    }
    Ok(())
}

pub async fn provision_profile(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_id: i64,
    profile_name: &str,
) -> Result<(), tonic::Status> {
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut **tx,
        profile_name,
        "exchange_rates",
    )
    .await?;
    let matches_profile = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM schemas WHERE id = $1 AND name = $2)",
    )
    .bind(schema_id)
    .bind(profile_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    if !matches_profile {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-bc0c793faa9d",
        ));
    }
    if profile_name != crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME {
        super::storage::register(tx, schema_id, profile_name).await?;
    }
    Ok(())
}
