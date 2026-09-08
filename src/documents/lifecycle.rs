use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::{DocumentFormat, provisioning};
use crate::capabilities::{ModuleContext, ProfileCopyContext, ProfileCopyPhase};

pub(crate) const LOCAL_TABLES: &[&str] = &[
    "enabled_document_templates",
    "document_template_bindings",
    "document_runs",
    "document_snapshots",
];

pub(crate) fn validate_table_name(name: &str) -> Result<(), Status> {
    if LOCAL_TABLES.contains(&common::alias::canonical_table_name(name).as_str())
        || common::alias::canonical_table_name(name) == "document_archive" {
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
    provisioning::provision_enabled_document_templates_system_table(
        tx,
        context.schema_id,
        context.profile_name,
    )
    .await?;
    let control: String = sqlx::query_scalar(
        "SELECT namespace.nspname FROM schemas profile JOIN pg_class relation ON relation.oid = profile.tableoid JOIN pg_namespace namespace ON namespace.oid = relation.relnamespace WHERE profile.id = $1",
    ).bind(context.schema_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let control_name = control;
    let control = quote_identifier(&control_name);
    let runs = provisioning::qualified(context.profile_name, "document_runs");
    let snapshots = provisioning::qualified(context.profile_name, "document_snapshots");
    let sql = include_str!("profile_storage.sql")
        .replace("{runs}", &runs)
        .replace("{snapshots}", &snapshots)
        .replace("{control}", &control);
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let bindings = provisioning::qualified(context.profile_name, "document_template_bindings");
    let present: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(&bindings)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if !present {
        let sql = include_str!("profile_bindings.sql")
            .replace("{bindings}", &bindings)
            .replace("{control}", &control);
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    }
    let declarations = match format {
        DocumentFormat::Typst => crate::modules::documents_typst::tables::declarations(context.profile_name, &control_name),
        DocumentFormat::PlainText => crate::modules::documents_text::tables::declarations(context.profile_name, &control_name),
    };
    for declaration in declarations {
        crate::catalog::registration::register(tx, format.module_id(), context.schema_id, context.profile_name, &declaration).await?;
    }
    Ok(())
}

pub(crate) async fn validate_deactivation(
    tx: &mut Transaction<'_, Postgres>,
    context: ModuleContext<'_>,
) -> Result<(), Status> {
    for name in LOCAL_TABLES {
        let table = provisioning::qualified(context.profile_name, name);
        let has_rows: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {table})"
        )))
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
    let source: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
        .bind(context.source_schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let enabled = provisioning::qualified(&source, "enabled_document_templates");
    let target = provisioning::qualified(context.target_profile_name, "enabled_document_templates");
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id FROM {enabled}")))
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
        sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {target} (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id) VALUES ($1, $2, $3, $4, $5)")))
            .bind(row.try_get::<i64, _>("template_id").map_err(crate::error::internal)?)
            .bind(version)
            .bind(row.try_get::<String, _>("template_name").map_err(crate::error::internal)?)
            .bind(row.try_get::<String, _>("input_table_name").map_err(crate::error::internal)?)
            .bind(target_root).execute(&mut **tx).await.map_err(crate::error::internal)?;
        super::blueprint::copy_bindings(tx, &source, context, version).await?;
    }
    super::tables::reindex_configuration(tx, context.target_profile_name).await?;
    Ok(())
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
