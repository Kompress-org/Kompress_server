use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::*;

impl CapabilityRegistry {
    pub(crate) async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: super::ProfileCopyPhase,
        context: &super::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        let selected = super::selection::for_schema_on(&mut **tx, context.source_schema_id).await?;
        selected.validate()?;
        for entry in &selected.entries {
            entry.profile_copy(tx, phase, context).await?;
        }
        Ok(())
    }

    pub(crate) async fn bootstrap(&self, tx: &mut Transaction<'_, Postgres>) -> Result<(), Status> {
        let scopes = sqlx::query!("SELECT id, name FROM schemas ORDER BY id")
            .fetch_all(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to load module scopes: {error}"))
            })?;
        for scope in scopes {
            let schema_id = scope.id;
            let profile_name = scope.name;
            let selected = super::selection::for_profile_on(&mut **tx, &profile_name).await?;
            selected.validate_data_dependencies()?;
            let context = super::ModuleContext {
                schema_id,
                profile_name: &profile_name,
                global: profile_name
                    == crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME,
            };
            for entry in &selected.entries {
                entry.bootstrap(tx, context).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        let selected = super::selection::for_schema_on(&mut **tx, schema_id).await?;
        selected.validate()?;
        for entry in &selected.entries {
            entry.delete_profile(tx, schema_id).await?;
        }
        Ok(())
    }
}
