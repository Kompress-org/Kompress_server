use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::table_spec::{ColumnSpec, StorageSpec, TableSpec};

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

#[cfg(test)]
mod configuration_tests {
    use super::*;
    use super::super::table_spec::{ColumnDefaults, ColumnType, DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope, RowWritePolicy, TableDefaults};

    fn declaration() -> TableSpec {
        TableSpec {
            name: "notes".into(),
            storage: StorageSpec {
                schema: "first".into(), relation: "notes".into(),
                columns: vec![ColumnSpec::new("title", ColumnType::Text), ColumnSpec::new("number", ColumnType::Integer)],
                row_scope: RowScope::All, row_writes: RowWritePolicy::Catalog,
                links: Vec::new(), projections: Vec::new(), deletion: DeletionPolicy::ManagedSoftDelete,
                history: HistoryPolicy::ManagedVersions, navigation: NavigationPolicy::Direct,
                created_at: Some("created_at".into()),
            },
            defaults: TableDefaults {
                columns: vec![
                    ColumnDefaults { physical_name: "title".into(), display_name: "Label".into(), required: false },
                    ColumnDefaults { physical_name: "number".into(), display_name: "title".into(), required: false },
                ],
                row_display_columns: vec!["title".into()],
            },
        }
    }

    #[test]
    fn configuration_keeps_storage_defaults_and_overrides_separate() {
        let mut spec = declaration();
        let storage = serde_json::to_value(&spec.storage).unwrap();
        let saved_columns = vec![ColumnSettings {
            physical_name: "title".into(), display_name: "Custom label".into(),
            module_required_override: Some(true),
        }];
        spec.defaults.columns[0].display_name = "New default".into();
        spec.defaults.row_display_columns = vec!["number".into()];
        spec.validate().unwrap();
        let untouched = configure(&spec, &[], None).unwrap();
        assert_eq!(untouched.columns[0].display_name, "New default");
        assert!(!untouched.columns[0].required);
        assert_eq!(untouched.row_display_columns, ["title"]);
        let custom = configure(&spec, &saved_columns, Some(&["title".into()])).unwrap();
        assert_eq!(custom.columns[0].display_name, "Custom label");
        assert!(custom.columns[0].required);
        assert_eq!(custom.row_display_columns, ["Custom label"]);
        assert_eq!(serde_json::to_value(&spec.storage).unwrap(), storage);
        assert_eq!(spec.defaults.columns[0].display_name, "New default");
        assert!(storage["columns"][0].get("display_name").is_none());
        assert!(storage["columns"][0].get("required").is_none());
        let mut mixed = storage;
        mixed["columns"][0]["display_name"] = "Alias".into();
        assert!(serde_json::from_value::<StorageSpec>(mixed).is_err());
    }

    #[test]
    fn configuration_preserves_explicit_false_across_not_null_changes() {
        let mut spec = declaration();
        let saved_columns = vec![ColumnSettings {
            physical_name: "title".into(), display_name: "Label".into(),
            module_required_override: Some(false),
        }];
        spec.defaults.columns[0].required = true;
        assert!(configure(&spec, &[], None).unwrap().columns[0].required);
        assert!(!configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        spec.storage.columns[0].not_null = true;
        assert!(configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        spec.storage.columns[0].not_null = false;
        assert!(!configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        assert!(configure(&spec, &[], Some(&[])).unwrap().row_display_columns.is_empty());
    }

    #[test]
    fn readonly_configuration_preserves_labels_without_applying_required_overrides() {
        let mut spec = declaration();
        spec.storage.row_writes = RowWritePolicy::Module;
        let saved_columns = vec![ColumnSettings {
            physical_name: "title".into(), display_name: "Client".into(),
            module_required_override: Some(true),
        }];
        let configured = configure(&spec, &saved_columns, None).unwrap();
        assert_eq!(configured.columns[0].display_name, "Client");
        assert_eq!(configured.row_display_columns, ["Client"]);
        assert!(!configured.columns[0].required);
        spec.storage.columns[0].not_null = true;
        assert!(configure(&spec, &saved_columns, None).unwrap().columns[0].required);
    }

    #[test]
    fn configuration_rejects_alias_conflicts_and_unknown_physical_labels() {
        let spec = declaration();
        for alias in ["", "id", "\u{1}KOMP_AC_PRESENTATION_1"] {
            let saved_columns = vec![ColumnSettings {
                physical_name: "title".into(), display_name: alias.into(),
                module_required_override: None,
            }];
            assert!(configure(&spec, &saved_columns, None).is_err());
        }
        for physical in ["Label", "missing"] {
            assert!(configure(&spec, &[], Some(&[physical.into()])).is_err());
        }
        let configured = configure(&spec, &[], Some(&["number".into()])).unwrap();
        assert_eq!(configured.row_display_columns, ["title"]);
    }

    #[test]
    fn declared_and_saved_aliases_use_the_public_alias_rules() {
        for alias in ["Account", "__registration_1", "number"] {
            let mut spec = declaration();
            spec.defaults.columns[0].display_name = alias.into();
            spec.validate().unwrap();
            let configured = configure(&spec, &[], None).unwrap();
            assert_eq!(configured.columns[0].display_name, alias);
            let saved = vec![ColumnSettings {
                physical_name: "title".into(), display_name: alias.into(), module_required_override: None,
            }];
            spec.defaults.columns[0].display_name = "New default".into();
            let configured = configure(&spec, &saved, None).unwrap();
            assert_eq!(configured.columns[0].display_name, alias);
            assert_eq!(configured.row_display_columns, [alias]);
        }
        for alias in ["", "id", "\u{1}KOMP_AC_PRESENTATION_1", "TITLE🙂"] {
            let mut spec = declaration();
            spec.defaults.columns[0].display_name = alias.into();
            assert!(spec.validate().is_err());
        }
    }

    #[test]
    fn configuration_defaults_must_match_physical_columns_exactly() {
        let spec = declaration();
        spec.validate().unwrap();
        let mut missing = spec.clone();
        missing.defaults.columns.pop();
        assert!(missing.validate().is_err());
        let mut unknown = spec.clone();
        unknown.defaults.columns[0].physical_name = "Label".into();
        assert!(unknown.validate().is_err());
        let mut duplicate = spec.clone();
        duplicate.defaults.columns[0].display_name = "TITLE".into();
        assert!(duplicate.validate().is_err());
        let mut duplicate_physical = spec;
        duplicate_physical.defaults.columns[0].physical_name = "number".into();
        assert!(duplicate_physical.validate().is_err());
    }

    #[test]
    fn saved_aliases_win_and_new_aliases_are_allocated_independently_of_column_order() {
        let mut spec = declaration();
        spec.storage.columns.push(ColumnSpec::new("third", ColumnType::Text));
        spec.defaults.columns.push(ColumnDefaults { physical_name: "third".into(), display_name: "title (2)".into(), required: false });
        let saved = vec![ColumnSettings { physical_name: "title".into(), display_name: "TITLE🙂".into(), module_required_override: None }];
        let configuration = configure(&spec, &saved, None).unwrap();
        assert_eq!(configuration.columns.iter().map(|column| column.display_name.as_str()).collect::<Vec<_>>(), ["TITLE🙂", "title (3)", "title (2)"]);
        spec.storage.columns.reverse();
        let reordered = configure(&spec, &saved, None).unwrap();
        for column in &configuration.columns {
            assert_eq!(reordered.columns.iter().find(|other| other.storage.physical_name == column.storage.physical_name).unwrap().display_name, column.display_name);
        }
        let saved = configuration.columns.iter().map(|column| ColumnSettings {
            physical_name: column.storage.physical_name.clone(), display_name: column.display_name.clone(), module_required_override: None,
        }).collect::<Vec<_>>();
        spec.defaults.columns[1].display_name = "Latest number".into();
        let repeated = configure(&spec, &saved, None).unwrap();
        assert_eq!(repeated.columns.iter().map(|column| column.display_name.as_str()).collect::<Vec<_>>(), ["title (2)", "title (3)", "TITLE🙂"]);
    }

    #[test]
    fn allocated_aliases_respect_utf8_limits_and_saved_aliases_must_be_unambiguous() {
        let mut spec = declaration();
        let label = "界".repeat(21);
        spec.defaults.columns[1].display_name = label.clone();
        let mut saved = vec![ColumnSettings { physical_name: "title".into(), display_name: label, module_required_override: None }];
        let configuration = configure(&spec, &saved, None).unwrap();
        assert_eq!(configuration.columns[1].display_name, format!("{} (2)", "界".repeat(19)));
        assert!(configuration.columns[1].display_name.len() <= common::alias::MAX_ALIAS_BYTES);
        saved.push(ColumnSettings { physical_name: "number".into(), display_name: saved[0].display_name.clone(), module_required_override: None });
        assert!(configure(&spec, &saved, None).is_err());
    }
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

pub(super) struct ConfiguredColumn {
    pub storage: ColumnSpec,
    pub display_name: String,
    pub required: bool,
}

pub(super) struct TableConfiguration {
    pub columns: Vec<ConfiguredColumn>,
    pub row_display_columns: Vec<String>,
}

#[derive(sqlx::FromRow)]
pub(super) struct ColumnSettings {
    physical_name: String,
    display_name: String,
    module_required_override: Option<bool>,
}

pub(super) async fn load_column_settings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<ColumnSettings>, Status> {
    sqlx::query_as(
        "SELECT physical_name, display_name, module_required_override
         FROM table_definition_columns WHERE table_definition_id = $1",
    ).bind(table_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)
}

pub(super) fn configure(
    spec: &TableSpec,
    saved_columns: &[ColumnSettings],
    display_override: Option<&[String]>,
) -> Result<TableConfiguration, Status> {
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    // Retained physical columns keep their aliases before any new column claims a name.
    for column in saved_columns.iter().filter(|column| spec.storage.columns.iter().any(|storage| storage.physical_name == column.physical_name)) {
        crate::table_definition::operations::post_table_definition::validate_column_alias(&column.display_name)?;
        names.insert(&column.display_name, &column.physical_name)?;
    }
    let mut pending = Vec::new();
    for storage in &spec.storage.columns {
        if saved_columns.iter().any(|column| column.physical_name == storage.physical_name) { continue; }
        let defaults = spec.defaults.columns.iter().find(|column| column.physical_name == storage.physical_name)
            .ok_or_else(|| Status::invalid_argument("Storage column has no module defaults"))?;
        crate::table_definition::operations::post_table_definition::validate_column_alias(&defaults.display_name)?;
        if names.physical(&defaults.display_name).is_ok() {
            pending.push(defaults);
        } else {
            names.insert(&defaults.display_name, &storage.physical_name)?;
        }
    }
    // Reserve available defaults before suffixes; declaration order must not change allocation.
    pending.sort_by(|left, right| left.physical_name.cmp(&right.physical_name));
    for defaults in pending {
        for number in 2_u64.. {
            let suffix = format!(" ({number})");
            let mut end = defaults.display_name.len().min(common::alias::MAX_ALIAS_BYTES - suffix.len());
            while !defaults.display_name.is_char_boundary(end) { end -= 1; }
            let alias = format!("{}{}", defaults.display_name[..end].trim_end(), suffix);
            crate::table_definition::operations::post_table_definition::validate_column_alias(&alias)?;
            if names.physical(&alias).is_err() {
                names.insert(&alias, &defaults.physical_name)?;
                break;
            }
        }
    }
    let columns = spec.storage.columns.iter().map(|storage| {
        let defaults = spec.defaults.columns.iter().find(|column| column.physical_name == storage.physical_name)
            .ok_or_else(|| Status::invalid_argument("Storage column has no module defaults"))?;
        let settings = saved_columns.iter().find(|column| column.physical_name == storage.physical_name);
        let display_name = names.alias(&storage.physical_name)?.to_string();
        Ok(ConfiguredColumn {
            storage: storage.clone(), display_name,
            required: storage.not_null || settings.filter(|_| spec.storage.catalog_managed())
                .and_then(|column| column.module_required_override).unwrap_or(defaults.required),
        })
    }).collect::<Result<Vec<_>, Status>>()?;
    let row_display_columns = display_override.unwrap_or(&spec.defaults.row_display_columns).iter().map(|physical| {
        if physical == "id" { return Ok(physical.clone()); }
        columns.iter().find(|column| &column.storage.physical_name == physical)
            .map(|column| column.display_name.clone())
            .ok_or_else(|| Status::failed_precondition("A configured row display column is no longer exposed"))
    }).collect::<Result<Vec<_>, Status>>()?;
    Ok(TableConfiguration { columns, row_display_columns })
}

pub(super) async fn reconcile_required_validations(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    declared: &TableSpec,
    configuration: &TableConfiguration,
) -> Result<(), Status> {
    if !declared.storage.catalog_managed() {
        return Ok(());
    }
    for column in &configuration.columns {
        let physical = &column.storage.physical_name;
        let exposed: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2)",
        ).bind(table_id).bind(physical).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !exposed {
            continue;
        }
        let stored = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
        ).bind(table_id).bind(physical).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let mut validation = match stored {
            Some(config) => crate::table_validation::config::deserialize_field_validation(physical.clone(), config)
                .map_err(crate::error::internal)?,
            None => crate::table_validation::config::default_field_validation(physical.clone(), &field_type(declared, &column.storage), column.required),
        };
        validation.required = column.required;
        crate::table_validation::repo::store_field_validation(
            tx, table_id, physical, validation, crate::table_validation::repo::RequiredSettingSource::Module,
            Some(&declared.storage),
        ).await?;
    }
    Ok(())
}

pub(super) async fn register(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    spec: &TableSpec,
    targets: &[LinkTarget],
    configuration: &TableConfiguration,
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
        for column in &configuration.columns {
            let validation = crate::table_validation::config::default_field_validation(
                column.storage.physical_name.clone(), &field_type(spec, &column.storage), column.required,
            );
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2)",
            ).bind(table_id).bind(&column.storage.physical_name).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !exists {
                crate::table_validation::repo::store_field_validation(
                    tx, table_id, &column.storage.physical_name, validation,
                    crate::table_validation::repo::RequiredSettingSource::Module, Some(&spec.storage),
                ).await?;
            }
        }
    }
    Ok(())
}
