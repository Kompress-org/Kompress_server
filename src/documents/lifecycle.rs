use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::DocumentFormat;
use crate::catalog::shared::collection_route::RouteCheck;
use crate::capabilities::contracts::{
    ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext, ProfileCopyContext, ProfileCopyPhase,
};

pub(crate) const PROFILE_TABLES: &[&str] = &[
    "active_templates",
    "doc_bindings",
    "doc_runs",
    "doc_snapshots",
];

pub(crate) fn validate_table_name(name: &str) -> Result<(), Status> {
    if PROFILE_TABLES.contains(&common::alias::canonical_table_name(name).as_str())
        || ["doc_templates", "doc_versions", "doc_template_heads", "doc_template_releases", "doc_draft_cycles"]
            .contains(&common::alias::canonical_table_name(name).as_str())
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dcef11d4bb50",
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6ecbe945beaf",
        ));
    }
    format.require_on(&mut **tx, context.profile_name).await?;
    Ok(())
}

/// A table that a document template is built on or reads from stays until the
/// template stops using it.
pub(crate) async fn definition(
    tx: &mut Transaction<'_, Postgres>,
    phase: DefinitionPhase,
    table: DefinitionContext<'_>,
) -> Result<(), Status> {
    let Some(table_id) = table.table_definition_id else {
        return Ok(());
    };
    if phase == DefinitionPhase::AfterChange && table.links_changed {
        super::autogenerate::active_routes(tx, table_id, RouteCheck::ChangeLinks).await?;
    }
    if phase != DefinitionPhase::BeforeDelete {
        return Ok(());
    }
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE root_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings WHERE source_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM doc_bindings binding
                        JOIN active_templates template ON template.schema_id = binding.schema_id
                            AND template.applied_template_version_id = binding.template_version_id
                        WHERE binding.table_definition_id = $1)",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if used || super::autogenerate::active_routes(tx, table_id, RouteCheck::DeleteTable).await?
        .iter().any(|route| route.via.as_ref().is_some_and(|via| via.table == table_id))
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-table-deletion-document",
        ));
    }
    Ok(())
}

/// A template names the table it reads, in whichever profile it is used.
pub(crate) async fn guard_table_rename(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<(), Status> {
    let used: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM active_templates WHERE root_table_definition_id = $1)",
    )
    .bind(table_id)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)?;
    if used {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-document-table-rename",
        ));
    }
    Ok(())
}

/// Removing a column would silently take its field out of the active template.
pub(crate) async fn column_restrictions(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
    let routes = super::autogenerate::active_routes(connection, table_id, RouteCheck::Columns).await?;
    let links: Vec<_> = routes.iter().flat_map(|route| {
        std::iter::once(route.column).chain(route.via.as_ref().map(|via| via.column))
    }).collect();
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT col.id FROM table_definition_columns col
         WHERE col.table_definition_id = $1 AND (col.id = ANY($2) OR EXISTS (
             SELECT 1 FROM doc_bindings binding
             JOIN active_templates template ON template.schema_id = binding.schema_id
                 AND template.applied_template_version_id = binding.template_version_id
             WHERE col.id IN (binding.column_definition_id, binding.source_column_definition_id)))
         ORDER BY col.id",
    )
    .bind(table_id).bind(&links)
    .fetch_all(connection)
    .await
    .map_err(crate::error::internal)?;
    Ok(ids
        .into_iter()
        .map(|id| (id, ColumnRestrictions { remove_error: Some("server-document-column-used"), ..Default::default() }))
        .collect())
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
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-2412ee846c21",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn delete_profile(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    let name: String = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema_id)
        .await
        .and_then(crate::catalog::repo::required)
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
    let rows = sqlx::query!("SELECT template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id FROM active_templates WHERE schema_id = $1", context.source_schema_id)
        .fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for row in rows {
        let root: i64 = row.root_table_definition_id;
        let Some(target_root) = context.table_id_map.get(&root) else {
            continue;
        };
        let version: i64 = row.applied_template_version_id;
        super::repo::ensure_enabled_template(
            tx,
            context.target_schema_id,
            row.template_id,
            version,
            &row.template_name,
            &row.input_table_name,
            *target_root,
        )
        .await?;
        super::blueprint::copy_bindings(tx, context, version).await?;
        super::autogenerate::source_tables(tx, context.target_schema_id, version, *target_root)
            .await.map_err(super::repo::status)?;
    }
    super::tables::reindex_configuration(tx, context.target_profile_name).await?;
    Ok(())
}
