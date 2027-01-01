use std::collections::HashSet;

use common::proto::kompress::table_definition::{
    CatalogFeature, ColumnPresentation, ResetModuleDefaultsRequest, ResetModuleDefaultsResponse,
    SetColumnRequiredRequest,
};
use tonic::Status;
use uuid::Uuid;

use super::post_table_definition::{
    TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
};
use crate::catalog::module_tables::table_spec::TableDefaults;
use crate::db::DatabaseContext;

struct ResetColumn {
    id: i64,
    physical_name: String,
    display_name: String,
    module_required_override: Option<bool>,
    child_reference: bool,
}

fn validate_selection(request: &ResetModuleDefaultsRequest) -> Result<(), Status> {
    if request.expected_table_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4329f0cb8921",
        ));
    }
    if request.column_alias_ids.is_empty()
        && request.column_required_ids.is_empty()
        && !request.reset_row_display_columns
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3ce8f702cf82",
        ));
    }
    for ids in [&request.column_alias_ids, &request.column_required_ids] {
        let mut seen = HashSet::new();
        for id in ids {
            if *id < 1 || !seen.insert(*id) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-fbe29a25bb3f",
                ));
            }
        }
    }
    Ok(())
}

pub async fn reset_module_defaults(
    db: &DatabaseContext,
    request: ResetModuleDefaultsRequest,
) -> Result<ResetModuleDefaultsResponse, Status> {
    reset_module_defaults_for_actor(db, request, None).await
}

pub(crate) async fn reset_module_defaults_for_actor(
    db: &DatabaseContext,
    request: ResetModuleDefaultsRequest,
    actor_id: Option<Uuid>,
) -> Result<ResetModuleDefaultsResponse, Status> {
    validate_selection(&request)?;
    let profile = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table_name = validate_table_identifier(
        &request.table_name,
        TableIdentifierKind::Reference {
            label: "Table name",
        },
    )?;
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db).await;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *tx,
        &profile,
        &table_name,
    )
    .await?;
    let table_id = resolved.table_definition_id;
    let table = sqlx::query!(
        "SELECT row_revision, module_row_display_columns_override
         FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE",
        table_id,
    )
    .fetch_one(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    let mut table_revision = table.row_revision;
    let display_override = table.module_row_display_columns_override;
    let policy = crate::catalog::shared::features::load(&mut *tx, table_id).await?;
    policy.require(CatalogFeature::ResetModuleDefaults)?;
    if table_revision != request.expected_table_revision {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-7354ec7031c8",
            &[
                ("v0", format!("{}", request.expected_table_revision)),
                ("v1", format!("{}", table_revision)),
            ],
        ));
    }
    if !request.column_alias_ids.is_empty() {
        policy.require(CatalogFeature::ColumnPresentation)?;
    }
    if !request.column_required_ids.is_empty() {
        policy.require(CatalogFeature::ColumnRequired)?;
    }
    if request.reset_row_display_columns {
        policy.require(CatalogFeature::RowDisplayColumns)?;
    }
    let defaults = crate::catalog::repo::storage_bindings::defaults_by_table(&mut *tx, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
    let defaults: TableDefaults =
        serde_json::from_value(defaults).map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::load(&mut *tx, table_id).await?;
    let storage = source
        .storage
        .as_ref()
        .ok_or_else(|| crate::error::internal("Module storage binding is missing"))?;
    let caller_schema_id =
        crate::table_definition::child_references::profile_schema_id(&mut *tx, &resolved.schema_name)
            .await?;
    let columns = sqlx::query_as!(
        ResetColumn,
        r#"SELECT id, physical_name, display_name, module_required_override,
                  child_link_column_id IS NOT NULL AS "child_reference!"
           FROM table_definition_columns
           WHERE table_definition_id = $1
             AND (scope_schema_id IS NULL OR scope_schema_id = $2)
           ORDER BY ordinal"#,
        table_id,
        caller_schema_id,
    )
    .fetch_all(&mut *tx)
    .await
    .map_err(crate::error::internal)?;
    for id in request
        .column_alias_ids
        .iter()
        .chain(&request.column_required_ids)
    {
        let column = columns
            .iter()
            .find(|column| column.id == *id)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-c8b750b6228c",
                    &[("v0", format!("{}", id))],
                )
            })?;
        if column.child_reference
            || !defaults
                .columns
                .iter()
                .any(|default| default.physical_name == column.physical_name)
            || !storage
                .columns
                .iter()
                .any(|stored| stored.physical_name == column.physical_name)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-e9ac9b3ae948",
                &[("v0", format!("{}", id))],
            ));
        }
    }

    let alias_ids: HashSet<i64> = request.column_alias_ids.iter().copied().collect();
    if columns.iter().any(|column| {
        alias_ids.contains(&column.id)
            && defaults.columns.iter().any(|default| {
                default.physical_name == column.physical_name
                    && default.display_name != column.display_name
            })
    }) {
        let presentation = columns
            .iter()
            .map(|column| {
                let alias = if alias_ids.contains(&column.id) {
                    &defaults
                        .columns
                        .iter()
                        .find(|default| default.physical_name == column.physical_name)
                        .ok_or_else(|| crate::error::internal("Column defaults are missing"))?
                        .display_name
                } else {
                    &column.display_name
                };
                Ok(ColumnPresentation {
                    column_id: column.id,
                    alias: alias.clone(),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        table_revision = super::set_column_presentation::execute_set_column_presentation(
            &mut tx,
            &resolved.schema_name,
            &resolved.table_name,
            table_revision,
            presentation,
            actor_id,
        )
        .await?
        .table_revision;
    }
    for id in &request.column_required_ids {
        let column = columns
            .iter()
            .find(|column| column.id == *id)
            .ok_or_else(|| crate::error::internal("Reset column is missing"))?;
        if column.module_required_override.is_none() {
            continue;
        }
        let default = defaults
            .columns
            .iter()
            .find(|default| default.physical_name == column.physical_name)
            .ok_or_else(|| crate::error::internal("Column defaults are missing"))?;
        let stored = storage
            .columns
            .iter()
            .find(|stored| stored.physical_name == column.physical_name)
            .ok_or_else(|| crate::error::internal("Storage column is missing"))?;
        table_revision = super::set_column_required::execute_set_column_required(
            &mut tx,
            SetColumnRequiredRequest {
                profile_name: resolved.schema_name.clone(),
                table_name: resolved.table_name.clone(),
                column_id: *id,
                required: stored.not_null || default.required,
                expected_table_revision: table_revision,
            },
            crate::table_validation::repo::RequiredSettingSource::Reset,
        )
        .await?
        .table_revision;
    }
    if request.reset_row_display_columns && display_override.is_some() {
        table_revision = super::set_row_display_columns::store_row_display_columns(
            &mut tx,
            table_id,
            defaults.row_display_columns,
            true,
        )
        .await?
        .table_revision;
    }
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(ResetModuleDefaultsResponse {
        success: true,
        table_revision,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_requires_an_explicit_valid_selection() {
        let mut request = ResetModuleDefaultsRequest {
            expected_table_revision: 1,
            ..Default::default()
        };
        assert!(validate_selection(&request).is_err());
        request.reset_row_display_columns = true;
        assert!(validate_selection(&request).is_ok());
        for ids in [vec![0], vec![-1], vec![1, 1]] {
            request.column_alias_ids = ids.clone();
            assert!(validate_selection(&request).is_err());
            request.column_alias_ids.clear();
            request.column_required_ids = ids;
            assert!(validate_selection(&request).is_err());
            request.column_required_ids.clear();
        }
        request.column_alias_ids = vec![1];
        request.column_required_ids = vec![1];
        assert!(validate_selection(&request).is_ok());
        request.expected_table_revision = 0;
        assert!(validate_selection(&request).is_err());
    }
}
