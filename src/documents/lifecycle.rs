use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::DocumentFormat;
use crate::capabilities::contracts::{ModuleContext, ProfileCopyContext, ProfileCopyPhase};

pub(crate) const PROFILE_TABLES: &[&str] = &[
    "enabled_document_templates",
    "document_template_bindings",
    "document_runs",
    "document_snapshots",
];

pub(crate) fn validate_table_name(name: &str) -> Result<(), Status> {
    if PROFILE_TABLES.contains(&common::alias::canonical_table_name(name).as_str())
        || ["document_archive", "document_templates", "document_template_versions"]
            .contains(&common::alias::canonical_table_name(name).as_str()) {
        return Err(Status::invalid_argument(
            "Table name is reserved for document storage",
        ));
    }
    Ok(())
}

pub(crate) async fn activate(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
    format: DocumentFormat,
) -> Result<(), Status> {
    if context.global {
        return Err(Status::invalid_argument(
            "Document modules are profile-only",
        ));
    }
    format.require_on(&mut **tx, context.profile_name).await?;
    Ok(())
}

pub(crate) async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    for name in PROFILE_TABLES {
        let table = *name;
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {table} WHERE schema_id = $1)"
        )))
        .bind(context.schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if has_rows {
            return Err(Status::failed_precondition(
                "Documents cannot be disabled while the profile has applied templates, bindings, or document history",
            ));
        }
    }
    let archived: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM document_archive WHERE schema_id = $1)")
            .bind(context.schema_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    if archived {
        return Err(Status::failed_precondition(
            "Documents cannot be disabled while the profile has finalized documents",
        ));
    }
    Ok(())
}

pub(crate) async fn delete_profile(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let name: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    validate_deactivation(
        tx,
        ModuleContext {
            schema_id,
            profile_name: &name,
            global: false,
        },
    )
    .await
}

pub(crate) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
    format: DocumentFormat,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::ProfileCreated || phase == ProfileCopyPhase::BeforeTables {
        return activate(
            tx,
            ModuleContext {
                schema_id: context.target_schema_id,
                profile_name: context.target_profile_name,
                global: false,
            },
            format,
        )
        .await;
    }
    if phase != ProfileCopyPhase::AfterTables {
        return Ok(());
    }
    format
        .require_on(&mut **tx, context.target_profile_name)
        .await?;
    let rows = sqlx::query("SELECT template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id FROM enabled_document_templates WHERE schema_id = $1")
        .bind(context.source_schema_id)
        .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for row in rows {
        let root: i64 = row
            .try_get("root_table_definition_id")
            .map_err(crate::error::internal)?;
        let Some(target_root) = context.table_id_map.get(&root) else {
            continue;
        };
        let version: i64 = row
            .try_get("applied_template_version_id")
            .map_err(crate::error::internal)?;
        sqlx::query("INSERT INTO enabled_document_templates (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id, schema_id) VALUES ($1, $2, $3, $4, $5, $6)")
            .bind(row.try_get::<i64, _>("template_id").map_err(crate::error::internal)?)
            .bind(version)
            .bind(row.try_get::<String, _>("template_name").map_err(crate::error::internal)?)
            .bind(row.try_get::<String, _>("input_table_name").map_err(crate::error::internal)?)
            .bind(target_root).bind(context.target_schema_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        super::blueprint::copy_bindings(tx, context, version).await?;
    }
    super::tables::reindex_configuration(tx, context.target_profile_name).await?;
    Ok(())
}
