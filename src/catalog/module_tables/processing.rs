use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::table_spec::{ColumnSpec, StorageSpec, TableSpec};
use common::proto::komp_ac::table_definition::ColumnDefinition;

pub(super) enum LinkTarget {
    ThisTable,
    Existing(i64),
}

impl LinkTarget {
    fn table_id(&self, owner: i64) -> i64 {
        match self {
            Self::ThisTable => owner,
            Self::Existing(id) => *id,
        }
    }
}

pub(super) async fn resolve(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    spec: &TableSpec,
) -> Result<(TableSpec, Vec<LinkTarget>), Status> {
    let mut spec = spec.clone();
    let mut targets = Vec::with_capacity(spec.storage.links.len());
    for link in &mut spec.storage.links {
        if common::alias::canonical_table_name(&link.target_table) == common::alias::canonical_table_name(&spec.name) {
            link.target_table = spec.name.clone();
            targets.push(LinkTarget::ThisTable);
            continue;
        }
        let target = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, profile, &link.target_table,
        ).await?;
        link.target_table = target.table_name;
        targets.push(LinkTarget::Existing(target.table_definition_id));
    }
    Ok((spec, targets))
}

pub(super) fn field_type(spec: &TableSpec, column: &ColumnSpec) -> String {
    spec.storage.links.iter().find(|link| link.column == column.physical_name)
        .map(|link| format!("link({})", link.target_table))
        .unwrap_or_else(|| column.column_type.field_type().into())
}

pub(super) async fn validate_change(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    previous: &StorageSpec,
    desired: &StorageSpec,
) -> Result<(), Status> {
    if previous.links != desired.links || previous.projections != desired.projections
        || ((previous.catalog_managed() || desired.catalog_managed())
            && (previous.schema != desired.schema || previous.relation != desired.relation || previous.row_scope != desired.row_scope))
    {
        require_empty_processing_state(tx, table_id).await?;
    }
    Ok(())
}

async fn require_empty_processing_state(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let (schema_id, profile, table, storage) = sqlx::query_as::<_, (i64, String, String, Option<serde_json::Value>)>(
        "SELECT definition.schema_id, profile.name, definition.table_name, binding.storage
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1",
    ).bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::from_metadata(schema_id, profile, table, storage)?;
    let populated: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE {})", source.physical_relation(), source.scope_predicate(),
    ))).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let dependent: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1)
         OR EXISTS (SELECT 1 FROM script_dependencies WHERE target_table_id = $1)
         OR EXISTS (SELECT 1 FROM table_row_archives WHERE table_definition_id = $1)",
    ).bind(table_id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if populated || dependent {
        return Err(Status::failed_precondition("Catalog storage, links, and projections cannot change while this profile has rows, history, or script dependencies"));
    }
    Ok(())
}

pub(super) async fn preserve_configuration(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    declared: &TableSpec,
    previous: &StorageSpec,
    columns: serde_json::Value,
    display_columns: Vec<String>,
) -> Result<TableSpec, Status> {
    let mut spec = declared.clone();
    if !previous.catalog_managed() {
        return Ok(spec);
    }
    let configured: Vec<ColumnDefinition> = serde_json::from_value(columns).map_err(crate::error::internal)?;
    let mappings = sqlx::query_as::<_, (String, String)>(
        "SELECT physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for column in &mut spec.storage.columns {
        let Some(old) = previous.columns.iter().find(|old| old.physical_name == column.physical_name) else { continue };
        let Some((_, alias)) = mappings.iter().find(|(physical, _)| physical == &column.physical_name) else { continue };
        if old.display_name == column.display_name {
            column.display_name = alias.clone();
        }
        if old.required == column.required {
            if let Some(configured) = configured.iter().find(|column| &column.name == alias) {
                column.required = configured.required;
            }
        }
    }
    let display = display_columns.into_iter().map(|alias| {
        if alias == "id" { return Some(alias); }
        let (physical, _) = mappings.iter().find(|(_, previous)| previous == &alias)?;
        spec.storage.columns.iter().find(|column| &column.physical_name == physical)
            .map(|column| column.display_name.clone())
    }).collect::<Option<Vec<_>>>();
    if let Some(display) = display {
        spec.row_display_columns = display;
    }
    spec.validate()?;
    Ok(spec)
}

pub(super) async fn reconcile_required_validations(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    previous: &StorageSpec,
    declared: &StorageSpec,
) -> Result<(), Status> {
    if !declared.catalog_managed() {
        return Ok(());
    }
    for column in &declared.columns {
        if !previous.columns.iter().any(|old| {
            old.physical_name == column.physical_name && old.required != column.required
        }) {
            continue;
        }
        let stored = sqlx::query_as::<_, (serde_json::Value, bool)>(
            "SELECT config, locked FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
        ).bind(table_id).bind(&column.physical_name).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let Some((config, locked)) = stored else { continue };
        let mut validation = crate::table_validation::config::deserialize_field_validation(
            column.physical_name.clone(), config,
        ).map_err(crate::error::internal)?;
        if validation.required == column.required {
            continue;
        }
        if locked || validation.locked {
            return Err(Status::failed_precondition(format!(
                "Required setting for storage column '{}' conflicts with locked validation", column.physical_name,
            )));
        }
        validation.required = column.required;
        let config = crate::table_validation::config::serialize_field_validation(&validation)?;
        sqlx::query("UPDATE table_validation_rules SET config = $3, updated_at = now() WHERE table_def_id = $1 AND data_key = $2")
            .bind(table_id).bind(&column.physical_name).bind(config)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    Ok(())
}

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    spec: &TableSpec,
    targets: &[LinkTarget],
) -> Result<(), Status> {
    let columns = sqlx::query_as::<_, (i64, String)>(
        "SELECT id, physical_name FROM table_definition_columns WHERE table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let column_id = |name: &str| -> Result<i64, Status> {
        columns.iter().find(|(_, physical)| physical == name).map(|(id, _)| *id)
            .ok_or_else(|| Status::invalid_argument(format!("Catalog column '{name}' is not exposed")))
    };
    let mut desired_links = spec.storage.links.iter().zip(targets).map(|(link, target)| {
        Ok((column_id(&link.column)?, target.table_id(table_id), link.version_column.clone()))
    }).collect::<Result<Vec<_>, Status>>()?;
    desired_links.sort();
    let stored_links = sqlx::query_as::<_, (i64, i64, String)>(
        "SELECT column_id, linked_table_id, version_column_name FROM table_definition_links WHERE source_table_id = $1 ORDER BY column_id",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;

    let mut desired_projections = Vec::with_capacity(spec.storage.projections.len());
    for projection in &spec.storage.projections {
        let output_id = column_id(&projection.output_column)?;
        let link_id = column_id(&projection.link_column)?;
        let target_id = desired_links.iter().find(|(id, _, _)| *id == link_id)
            .map(|(_, target, _)| *target)
            .ok_or_else(|| Status::invalid_argument("Projection link is not declared"))?;
        let source = sqlx::query_as::<_, (i64, String, Option<i64>)>(
            "SELECT column_meta.id, column_meta.field_type, link.linked_table_id
             FROM table_definition_columns column_meta
             LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
             WHERE column_meta.table_definition_id = $1 AND column_meta.physical_name = $2",
        ).bind(target_id).bind(&projection.source_column)
            .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::invalid_argument("Projection source column is not exposed by the target catalog"))?;
        let output = spec.storage.columns.iter().find(|column| column.physical_name == projection.output_column)
            .ok_or_else(|| Status::invalid_argument("Projection output is not exposed"))?;
        let output_target = desired_links.iter().find(|(id, _, _)| *id == output_id).map(|(_, target, _)| *target);
        let source_target = if target_id == table_id {
            desired_links.iter().find(|(id, _, _)| *id == source.0).map(|(_, target, _)| *target)
        } else { source.2 };
        if source_target != output_target
            || crate::table_definition::models::map_field_type(&source.1)?
                != crate::table_definition::models::map_field_type(&field_type(spec, output))?
        {
            return Err(Status::invalid_argument("Projection source and output types or link targets differ"));
        }
        let scripted: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2)",
        ).bind(table_id).bind(&projection.output_column)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if scripted {
            return Err(Status::failed_precondition("A scripted column cannot also be a linked projection"));
        }
        desired_projections.push((output_id, link_id, source.0));
    }
    desired_projections.sort();
    let stored_projections = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT projection.output_column_id, projection.link_column_id, projection.source_column_id
         FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         WHERE output.table_definition_id = $1 ORDER BY projection.output_column_id",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if desired_links != stored_links || desired_projections != stored_projections {
        require_empty_processing_state(tx, table_id).await?;
        sqlx::query("DELETE FROM table_definition_link_projections projection USING table_definition_columns output WHERE output.id = projection.output_column_id AND output.table_definition_id = $1")
            .bind(table_id).execute(&mut **tx).await.map_err(crate::error::internal)?;
        for (column, target, version) in &desired_links {
            sqlx::query(
                "INSERT INTO table_definition_links (column_id, source_table_id, linked_table_id, version_column_name)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (column_id) DO UPDATE
                 SET linked_table_id = EXCLUDED.linked_table_id, version_column_name = EXCLUDED.version_column_name",
            ).bind(column).bind(table_id).bind(target).bind(version)
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        let desired_columns = desired_links.iter().map(|(column, _, _)| *column).collect::<Vec<_>>();
        sqlx::query("DELETE FROM table_definition_links WHERE source_table_id = $1 AND NOT (column_id = ANY($2))")
            .bind(table_id).bind(desired_columns).execute(&mut **tx).await.map_err(crate::error::internal)?;
        for (output, link, source) in &desired_projections {
            sqlx::query("INSERT INTO table_definition_link_projections (output_column_id, link_column_id, source_column_id) VALUES ($1, $2, $3)")
                .bind(output).bind(link).bind(source).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    if spec.storage.catalog_managed() {
        for column in &spec.storage.columns {
            let validation = crate::table_validation::config::default_field_validation(
                column.physical_name.clone(), &field_type(spec, column), column.required,
            );
            let config = crate::table_validation::config::serialize_field_validation(&validation)?;
            sqlx::query("INSERT INTO table_validation_rules (table_def_id, data_key, config) VALUES ($1, $2, $3) ON CONFLICT (table_def_id, data_key) DO NOTHING")
                .bind(table_id).bind(&column.physical_name).bind(config)
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
    }
    Ok(())
}
