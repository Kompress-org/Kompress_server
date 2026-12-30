use std::collections::BTreeMap;

use common::blueprint::{
    ModuleColumnCustomization, ModuleTableCustomization, ScriptDeclaration, ValidationDeclaration,
};
use common::field_type::FieldType;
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
        if common::alias::canonical_table_name(&link.target_table)
            == common::alias::canonical_table_name(&spec.name)
        {
            link.target_table = spec.name.clone();
            targets.push(LinkTarget::ThisTable);
            continue;
        }
        let target = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx,
            profile,
            &link.target_table,
        )
        .await?;
        link.target_table = target.table_name;
        targets.push(LinkTarget::Existing(target.table_definition_id));
    }
    Ok((spec, targets))
}

pub(super) fn field_type(spec: &TableSpec, column: &ColumnSpec) -> Result<FieldType, Status> {
    spec.storage
        .links
        .iter()
        .find(|link| link.column == column.physical_name)
        .map(|link| FieldType::Link(link.target_table.clone()))
        .or_else(|| {
            spec.defaults
                .columns
                .iter()
                .find(|defaults| defaults.physical_name == column.physical_name)
                .and_then(|defaults| defaults.logical_type.clone())
        })
        .map_or_else(|| super::table_spec::storage_field_type(column.column_type), Ok)
}

pub(super) async fn validate_change(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    previous: &StorageSpec,
    desired: &StorageSpec,
) -> Result<(), Status> {
    if previous.links != desired.links
        || previous.projections != desired.projections
        || ((previous.catalog_managed() || desired.catalog_managed())
            && (previous.schema != desired.schema
                || previous.relation != desired.relation
                || previous.row_scope != desired.row_scope))
    {
        require_empty_processing_state(tx, table_id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod configuration_tests {
    use super::super::table_spec::{
        ColumnDefaults, ColumnType, DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope,
        RowWritePolicy, TableDefaults,
    };
    use super::*;

    fn declaration() -> TableSpec {
        TableSpec {
            name: "notes".into(),
            storage: StorageSpec {
                schema: "first".into(),
                relation: "notes".into(),
                columns: vec![
                    ColumnSpec::new("title", ColumnType::Text),
                    ColumnSpec::new("number", ColumnType::Integer),
                ],
                row_scope: RowScope::All,
                row_writes: RowWritePolicy::Catalog,
                links: Vec::new(),
                projections: Vec::new(),
                deletion: DeletionPolicy::ManagedSoftDelete,
                history: HistoryPolicy::ManagedVersions,
                navigation: NavigationPolicy::Direct,
                created_at: Some("created_at".into()),
            },
            defaults: TableDefaults {
                columns: vec![
                    ColumnDefaults {
                        physical_name: "title".into(),
                        display_name: "Label".into(),
                        required: false,
                        logical_type: None,
                        hidden_from_forms: false,
                    },
                    ColumnDefaults {
                        physical_name: "number".into(),
                        display_name: "title".into(),
                        required: false,
                        logical_type: None,
                        hidden_from_forms: false,
                    },
                ],
                row_display_columns: vec!["title".into()],
            },
        }
    }

    #[test]
    fn portable_customization_uses_physical_identity_and_rejects_alias_collisions() {
        let mut customization = ModuleTableCustomization {
            module: "example".into(),
            table: "notes".into(),
            columns: BTreeMap::from([
                (
                    "title".to_string(),
                    ModuleColumnCustomization {
                        alias: Some("number".into()),
                        ..Default::default()
                    },
                ),
                (
                    "number".to_string(),
                    ModuleColumnCustomization {
                        alias: Some("Renamed number".into()),
                        required: Some(true),
                        ..Default::default()
                    },
                ),
            ]),
            row_display_columns: Some(vec!["number".into()]),
            validations: vec![],
            scripts: vec![],
        };
        assert!(validate_customization(&customization).is_ok());
        customization.row_display_columns = Some(vec!["Renamed number".into()]);
        assert!(validate_customization(&customization).is_err());
        customization.row_display_columns = Some(vec!["number".into(), "number".into()]);
        assert!(validate_customization(&customization).is_err());
        customization.row_display_columns = None;
        customization.columns.get_mut("number").unwrap().alias = Some(" NUMBER ".into());
        assert!(validate_customization(&customization).is_err());
        customization.columns.get_mut("number").unwrap().alias = Some("Title".into());
        customization.columns.get_mut("title").unwrap().alias = Some("title".into());
        assert!(validate_customization(&customization).is_err());
    }

    #[test]
    fn untouched_module_tables_export_nothing() {
        let customization = ModuleTableCustomization {
            module: "example".into(),
            table: "notes".into(),
            columns: BTreeMap::new(),
            row_display_columns: None,
            validations: vec![],
            scripts: vec![],
        };
        assert!(customization.is_empty());
        assert_eq!(
            serde_json::to_value(&customization).unwrap(),
            serde_json::json!({ "module": "example", "table": "notes" })
        );
    }

    #[test]
    fn configuration_keeps_storage_defaults_and_overrides_separate() {
        let mut spec = declaration();
        let storage = serde_json::to_value(&spec.storage).unwrap();
        let saved_columns = vec![ColumnSettings {
            physical_name: "title".into(),
            display_name: "Custom label".into(),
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
            physical_name: "title".into(),
            display_name: "Label".into(),
            module_required_override: Some(false),
        }];
        spec.defaults.columns[0].required = true;
        assert!(configure(&spec, &[], None).unwrap().columns[0].required);
        assert!(!configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        spec.storage.columns[0].not_null = true;
        assert!(configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        spec.storage.columns[0].not_null = false;
        assert!(!configure(&spec, &saved_columns, None).unwrap().columns[0].required);
        assert!(
            configure(&spec, &[], Some(&[]))
                .unwrap()
                .row_display_columns
                .is_empty()
        );
    }

    #[test]
    fn readonly_configuration_preserves_labels_without_applying_required_overrides() {
        let mut spec = declaration();
        spec.storage.row_writes = RowWritePolicy::Module;
        let saved_columns = vec![ColumnSettings {
            physical_name: "title".into(),
            display_name: "Client".into(),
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
        for alias in ["", "id", "\u{1}KOMPRESS_PRESENTATION_1"] {
            let saved_columns = vec![ColumnSettings {
                physical_name: "title".into(),
                display_name: alias.into(),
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
                physical_name: "title".into(),
                display_name: alias.into(),
                module_required_override: None,
            }];
            spec.defaults.columns[0].display_name = "New default".into();
            let configured = configure(&spec, &saved, None).unwrap();
            assert_eq!(configured.columns[0].display_name, alias);
            assert_eq!(configured.row_display_columns, [alias]);
        }
        for alias in ["", "id", "\u{1}KOMPRESS_PRESENTATION_1", "TITLE🙂"] {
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
        spec.storage
            .columns
            .push(ColumnSpec::new("third", ColumnType::Text));
        spec.defaults.columns.push(ColumnDefaults {
            physical_name: "third".into(),
            display_name: "title (2)".into(),
            required: false,
            logical_type: None,
            hidden_from_forms: false,
        });
        let saved = vec![ColumnSettings {
            physical_name: "title".into(),
            display_name: "TITLE🙂".into(),
            module_required_override: None,
        }];
        let configuration = configure(&spec, &saved, None).unwrap();
        assert_eq!(
            configuration
                .columns
                .iter()
                .map(|column| column.display_name.as_str())
                .collect::<Vec<_>>(),
            ["TITLE🙂", "title (3)", "title (2)"]
        );
        spec.storage.columns.reverse();
        let reordered = configure(&spec, &saved, None).unwrap();
        for column in &configuration.columns {
            assert_eq!(
                reordered
                    .columns
                    .iter()
                    .find(|other| other.storage.physical_name == column.storage.physical_name)
                    .unwrap()
                    .display_name,
                column.display_name
            );
        }
        let saved = configuration
            .columns
            .iter()
            .map(|column| ColumnSettings {
                physical_name: column.storage.physical_name.clone(),
                display_name: column.display_name.clone(),
                module_required_override: None,
            })
            .collect::<Vec<_>>();
        spec.defaults.columns[1].display_name = "Latest number".into();
        let repeated = configure(&spec, &saved, None).unwrap();
        assert_eq!(
            repeated
                .columns
                .iter()
                .map(|column| column.display_name.as_str())
                .collect::<Vec<_>>(),
            ["title (2)", "title (3)", "TITLE🙂"]
        );
    }

    #[test]
    fn allocated_aliases_respect_utf8_limits_and_saved_aliases_must_be_unambiguous() {
        let mut spec = declaration();
        let label = "界".repeat(21);
        spec.defaults.columns[1].display_name = label.clone();
        let mut saved = vec![ColumnSettings {
            physical_name: "title".into(),
            display_name: label,
            module_required_override: None,
        }];
        let configuration = configure(&spec, &saved, None).unwrap();
        assert_eq!(
            configuration.columns[1].display_name,
            format!("{} (2)", "界".repeat(19))
        );
        assert!(configuration.columns[1].display_name.len() <= common::alias::MAX_ALIAS_BYTES);
        saved.push(ColumnSettings {
            physical_name: "number".into(),
            display_name: saved[0].display_name.clone(),
            module_required_override: None,
        });
        assert!(configure(&spec, &saved, None).is_err());
    }
}

async fn require_empty_processing_state(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    let metadata = sqlx::query!(
        r#"SELECT definition.schema_id, profile.name, definition.table_name, binding.storage AS "storage?"
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1"#,
        table_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::from_metadata(
        metadata.schema_id,
        metadata.name,
        metadata.table_name,
        metadata.storage,
    )?;
    let populated: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE {})",
        source.physical_relation(),
        source.scope_predicate(),
    )))
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let dependent: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1)
         OR EXISTS (SELECT 1 FROM script_dependencies WHERE target_table_id = $1)
         OR EXISTS (SELECT 1 FROM table_row_versions WHERE table_definition_id = $1)
         OR EXISTS (SELECT 1 FROM record_versions WHERE member_tables @> ARRAY[$1::bigint])",
    ).bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if populated || dependent {
        return Err(Status::failed_precondition(crate::i18n::text(
            "server-extra-17dcdf081275",
        )));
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

pub(super) struct ColumnSettings {
    physical_name: String,
    display_name: String,
    module_required_override: Option<bool>,
}

pub(super) async fn load_column_settings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<ColumnSettings>, Status> {
    sqlx::query_as!(
        ColumnSettings,
        "SELECT physical_name, display_name, module_required_override
         FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

pub(super) fn configure(
    spec: &TableSpec,
    saved_columns: &[ColumnSettings],
    display_override: Option<&[String]>,
) -> Result<TableConfiguration, Status> {
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    // Retained physical columns keep their aliases before any new column claims a name.
    for column in saved_columns.iter().filter(|column| {
        spec.storage
            .columns
            .iter()
            .any(|storage| storage.physical_name == column.physical_name)
    }) {
        crate::table_definition::operations::post_table_definition::validate_column_alias(
            &column.display_name,
        )?;
        names.insert(&column.display_name, &column.physical_name)?;
    }
    let mut pending = Vec::new();
    for storage in &spec.storage.columns {
        if saved_columns
            .iter()
            .any(|column| column.physical_name == storage.physical_name)
        {
            continue;
        }
        let defaults = spec
            .defaults
            .columns
            .iter()
            .find(|column| column.physical_name == storage.physical_name)
            .ok_or_else(|| {
                Status::invalid_argument(crate::i18n::text("server-extra-0aed53c3aa19"))
            })?;
        crate::table_definition::operations::post_table_definition::validate_column_alias(
            &defaults.display_name,
        )?;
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
            let mut end = defaults
                .display_name
                .len()
                .min(common::alias::MAX_ALIAS_BYTES - suffix.len());
            while !defaults.display_name.is_char_boundary(end) {
                end -= 1;
            }
            let alias = format!("{}{}", defaults.display_name[..end].trim_end(), suffix);
            crate::table_definition::operations::post_table_definition::validate_column_alias(
                &alias,
            )?;
            if names.physical(&alias).is_err() {
                names.insert(&alias, &defaults.physical_name)?;
                break;
            }
        }
    }
    let columns = spec
        .storage
        .columns
        .iter()
        .map(|storage| {
            let defaults = spec
                .defaults
                .columns
                .iter()
                .find(|column| column.physical_name == storage.physical_name)
                .ok_or_else(|| {
                    Status::invalid_argument(crate::i18n::text("server-extra-0aed53c3aa19"))
                })?;
            let settings = saved_columns
                .iter()
                .find(|column| column.physical_name == storage.physical_name);
            let display_name = names.alias(&storage.physical_name)?.to_string();
            Ok(ConfiguredColumn {
                storage: storage.clone(),
                display_name,
                required: storage.not_null
                    || settings
                        .filter(|_| spec.storage.catalog_managed())
                        .and_then(|column| column.module_required_override)
                        .unwrap_or(defaults.required),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let row_display_columns = display_override
        .unwrap_or(&spec.defaults.row_display_columns)
        .iter()
        .map(|physical| {
            if physical == "id" {
                return Ok(physical.clone());
            }
            columns
                .iter()
                .find(|column| &column.storage.physical_name == physical)
                .map(|column| column.display_name.clone())
                .ok_or_else(|| {
                    Status::failed_precondition(crate::i18n::text("server-extra-2567ec8e35c9"))
                })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    Ok(TableConfiguration {
        columns,
        row_display_columns,
    })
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
        let exposed: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2) AS "exposed!""#,
            table_id, physical,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if !exposed {
            continue;
        }
        let stored = sqlx::query_scalar!(
            "SELECT config FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2 FOR UPDATE",
            table_id, physical,
        ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        let mut validation = match stored {
            Some(config) => crate::table_validation::config::deserialize_field_validation(
                physical.clone(),
                config,
            )
            .map_err(crate::error::internal)?,
            None => crate::table_validation::config::default_field_validation(
                physical.clone(),
                &field_type(declared, &column.storage)?,
                column.required,
            ),
        };
        validation.required = column.required;
        crate::table_validation::repo::store_field_validation(
            tx,
            table_id,
            physical,
            validation,
            crate::table_validation::repo::RequiredSettingSource::Module,
            Some(&declared.storage),
        )
        .await?;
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
    let columns = sqlx::query!(
        "SELECT id, physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|column| (column.id, column.physical_name))
    .collect::<Vec<_>>();
    let column_id = |name: &str| -> Result<i64, Status> {
        columns
            .iter()
            .find(|(_, physical)| physical == name)
            .map(|(id, _)| *id)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-extra-ddff9763dbad",
                    &[("v0", format!("{}", name))],
                )
            })
    };
    let mut desired_links = spec
        .storage
        .links
        .iter()
        .zip(targets)
        .map(|(link, target)| {
            Ok((
                column_id(&link.column)?,
                target.table_id(table_id),
                link.version_column.clone(),
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    desired_links.sort();
    let stored_links = sqlx::query!(
        "SELECT column_id, linked_table_id, version_column_name, mode FROM table_definition_links WHERE source_table_id = $1 ORDER BY column_id",
        table_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?
        .into_iter().map(|row| {
            if crate::table_definition::models::parse_link_mode(row.mode)? != common::proto::kompress::table_definition::LinkMode::Copied {
                return Err(crate::error::internal("Module table links must be COPIED"));
            }
            Ok((row.column_id, row.linked_table_id, row.version_column_name))
        }).collect::<Result<Vec<_>, Status>>()?;

    let mut desired_projections = Vec::with_capacity(spec.storage.projections.len());
    for projection in &spec.storage.projections {
        let output_id = column_id(&projection.output_column)?;
        let link_id = column_id(&projection.link_column)?;
        let target_id = desired_links
            .iter()
            .find(|(id, _, _)| *id == link_id)
            .map(|(_, target, _)| *target)
            .ok_or_else(|| {
                Status::invalid_argument(crate::i18n::text("server-extra-d4ed59eeba8c"))
            })?;
        let source = sqlx::query!(
            r#"SELECT column_meta.id AS "id!", column_meta.field_type AS "field_type!", link.linked_table_id AS "linked_table_id?"
             FROM table_definition_columns column_meta
             LEFT JOIN table_definition_links link ON link.column_id = column_meta.id
             WHERE column_meta.table_definition_id = $1 AND column_meta.child_link_column_id IS NULL AND column_meta.physical_name = $2"#,
            target_id,
            &projection.source_column,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::invalid_argument(crate::i18n::text("server-extra-2c1166c6ce69")))?;
        let source = (
            source.id,
            crate::table_definition::models::decode_field_type(&source.field_type, "field_type")
                .map_err(crate::error::internal)?,
            source.linked_table_id,
        );
        let output = spec
            .storage
            .columns
            .iter()
            .find(|column| column.physical_name == projection.output_column)
            .ok_or_else(|| {
                Status::invalid_argument(crate::i18n::text("server-extra-ae95c2daa4c8"))
            })?;
        let output_target = desired_links
            .iter()
            .find(|(id, _, _)| *id == output_id)
            .map(|(_, target, _)| *target);
        let source_target = if target_id == table_id {
            desired_links
                .iter()
                .find(|(id, _, _)| *id == source.0)
                .map(|(_, target, _)| *target)
        } else {
            source.2
        };
        if source_target != output_target
            || crate::table_definition::models::field_type_sql(&source.1)
                != crate::table_definition::models::field_type_sql(&field_type(spec, output)?)
        {
            return Err(Status::invalid_argument(crate::i18n::text(
                "server-extra-e073ad2212c6",
            )));
        }
        let scripted: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2) AS "scripted!""#,
            table_id, &projection.output_column,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if scripted {
            return Err(Status::failed_precondition(crate::i18n::text(
                "server-extra-137e6ec64187",
            )));
        }
        desired_projections.push((output_id, link_id, source.0));
    }
    desired_projections.sort();
    let stored_projections = sqlx::query!(
        "SELECT projection.output_column_id, projection.link_column_id, projection.source_column_id
         FROM table_definition_link_projections projection
         JOIN table_definition_columns output ON output.id = projection.output_column_id
         WHERE output.table_definition_id = $1 ORDER BY projection.output_column_id",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|projection| {
        (
            projection.output_column_id,
            projection.link_column_id,
            projection.source_column_id,
        )
    })
    .collect::<Vec<_>>();
    if desired_links != stored_links || desired_projections != stored_projections {
        require_empty_processing_state(tx, table_id).await?;
        sqlx::query!("DELETE FROM table_definition_link_projections projection USING table_definition_columns output WHERE output.id = projection.output_column_id AND output.table_definition_id = $1", table_id)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        for (column, target, version) in &desired_links {
            sqlx::query!(
                "INSERT INTO table_definition_links (column_id, source_table_id, linked_table_id, version_column_name, mode)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (column_id) DO UPDATE
                 SET linked_table_id = EXCLUDED.linked_table_id, version_column_name = EXCLUDED.version_column_name, mode = EXCLUDED.mode",
                *column, table_id, *target, version,
                common::proto::kompress::table_definition::LinkMode::Copied as i16,
            ).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        let desired_columns = desired_links
            .iter()
            .map(|(column, _, _)| *column)
            .collect::<Vec<_>>();
        sqlx::query!("DELETE FROM table_definition_links WHERE source_table_id = $1 AND NOT (column_id = ANY($2))", table_id, &desired_columns)
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        crate::table_definition::child_references::sync_for_child_table(tx, table_id).await?;
        for (output, link, source) in &desired_projections {
            // Module links are COPIED, so their linked values are too.
            sqlx::query!("INSERT INTO table_definition_link_projections (output_column_id, link_column_id, source_column_id, mode) VALUES ($1, $2, $3, $4)",
                *output, *link, *source,
                common::proto::kompress::table_definition::LinkMode::Copied as i16,
            ).execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        let schema_id = crate::catalog::repo::tables::schema_id_by_id(&mut **tx, table_id)
            .await.and_then(crate::catalog::repo::required).map_err(crate::error::internal)?;
        crate::table_script::ledger_sources::validate(tx, schema_id).await?;
    }
    if !desired_projections.is_empty() || !stored_projections.is_empty() {
        crate::catalog::shared::link_paths::validate_definition(tx, table_id).await?;
    }
    if spec.storage.catalog_managed() {
        for column in &configuration.columns {
            let validation = crate::table_validation::config::default_field_validation(
                column.storage.physical_name.clone(),
                &field_type(spec, &column.storage)?,
                column.required,
            );
            let exists: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM table_validation_rules WHERE table_def_id = $1 AND data_key = $2) AS "exists!""#,
                table_id, &column.storage.physical_name,
            ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !exists {
                crate::table_validation::repo::store_field_validation(
                    tx,
                    table_id,
                    &column.storage.physical_name,
                    validation,
                    crate::table_validation::repo::RequiredSettingSource::Module,
                    Some(&spec.storage),
                )
                .await?;
            }
        }
    }
    Ok(())
}

/// Checks a customization on its own: its aliases, and that it names each
/// physical column at most once per kind.
pub(crate) fn validate_customization(customization: &ModuleTableCustomization) -> Result<(), Status> {
    let mut names = crate::catalog::shared::row_data::ColumnNames::default();
    for (physical, column) in &customization.columns {
        if let Some(alias) = &column.alias {
            crate::catalog::shared::aliasing::validate_visible_alias(alias, "Column alias")?;
            names.insert(alias, physical).map_err(|_| {
                Status::invalid_argument(crate::i18n::text("server-extra-b18e2d5df08e"))
            })?;
        }
    }
    if let Some(physical) = customization
        .physical_columns()
        .find(|physical| !crate::catalog::shared::object_naming::is_physical_identifier(physical))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-7d0b2b63e80c",
            &[
                ("v0", "Module table column".to_owned()),
                ("v1", physical.to_owned()),
            ],
        ));
    }
    if customization.row_display_columns.as_ref().is_some_and(|columns| {
        let mut seen = std::collections::HashSet::new();
        columns.iter().any(|column| !seen.insert(column))
    }) {
        return Err(Status::invalid_argument(crate::i18n::text(
            "server-extra-cde43bd3c513",
        )));
    }
    for (keys, label) in [
        (
            customization
                .validations
                .iter()
                .map(|item| item.column.as_str())
                .collect::<Vec<_>>(),
            "validation",
        ),
        (
            customization
                .scripts
                .iter()
                .map(|item| item.column.as_str())
                .collect::<Vec<_>>(),
            "script",
        ),
    ] {
        let mut seen = std::collections::HashSet::new();
        if keys.iter().any(|key| !seen.insert(key)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-extra-050c4a824f5e",
                &[("v0", format!("{}", label))],
            ));
        }
    }
    Ok(())
}

/// The customizations of every module table in a profile, as differences
/// from the defaults each module declares. Untouched tables are left out.
pub(crate) async fn export_customizations(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<ModuleTableCustomization>, Status> {
    let tables = sqlx::query!(
        "SELECT definition.id, binding.owner_module, definition.table_name, definition.module_row_display_columns_override, binding.defaults
         FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.deleted = FALSE
         ORDER BY binding.owner_module, definition.table_name",
        schema_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut customizations = Vec::new();
    for stored in tables {
        let (table_id, module, table, row_display_columns) = (
            stored.id,
            stored.owner_module,
            stored.table_name,
            stored.module_row_display_columns_override,
        );
        let defaults: super::table_spec::TableDefaults =
            serde_json::from_value(stored.defaults).map_err(crate::error::internal)?;
        let mut columns = BTreeMap::new();
        let mut field_types = std::collections::HashMap::new();
        let rows = sqlx::query!(
            "SELECT id, physical_name, field_type, display_name, module_required_override, hidden_from_forms
             FROM table_definition_columns
             WHERE table_definition_id = $1 AND child_link_column_id IS NULL ORDER BY ordinal",
            table_id,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for row in rows {
            let physical = row.physical_name;
            let display_name = row.display_name;
            field_types.insert(
                physical.clone(),
                crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
                    .map_err(crate::error::internal)?,
            );
            let aliases = sqlx::query!(
                "SELECT canonical_value, display_alias FROM column_option_value_aliases WHERE column_id = $1 ORDER BY canonical_value",
                row.id,
            ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            let default = defaults
                .columns
                .iter()
                .find(|column| column.physical_name == physical);
            let hidden = row.hidden_from_forms;
            let column = ModuleColumnCustomization {
                alias: (default.map(|column| column.display_name.as_str())
                    != Some(display_name.as_str()))
                .then_some(display_name),
                required: row.module_required_override,
                hidden_from_forms: (default.map(|column| column.hidden_from_forms)
                    != Some(hidden))
                .then_some(hidden),
                option_aliases: aliases
                    .into_iter()
                    .filter(|_| crate::column_types::registry::program_options(&field_types[&physical]).is_none())
                    .map(|alias| common::blueprint::OptionAliasContract {
                        canonical_value: alias.canonical_value,
                        display_alias: alias.display_alias,
                    })
                    .collect(),
            };
            if !column.is_empty() {
                columns.insert(physical, column);
            }
        }
        let features = crate::catalog::shared::features::load(&mut **tx, table_id).await?;
        let mut validations = Vec::new();
        let mut scripts = Vec::new();
        if features.supports(common::proto::kompress::table_definition::CatalogFeature::Validation) {
            let rows = sqlx::query!(
                "SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
                table_id,
            ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            for rule in rows {
                let (data_key, config, locked) = (rule.data_key, rule.config, rule.locked);
                let stored = crate::table_validation::config::deserialize_field_validation(
                    data_key.clone(),
                    config,
                )
                .map_err(crate::error::internal)?;
                let field_type = field_types.get(&data_key).ok_or_else(|| {
                    crate::error::internal(format!("Validation names a missing column '{data_key}'"))
                })?;
                let base = crate::table_validation::config::default_field_validation(
                    data_key.clone(),
                    field_type,
                    stored.required,
                );
                let changes =
                    crate::table_validation::config::field_validation_changes(field_type, &base, &stored)?;
                if !changes.is_empty() || locked {
                    validations.push(ValidationDeclaration {
                        column: data_key,
                        changes,
                        locked,
                    });
                }
            }
            let rows = sqlx::query!(
                "SELECT target_column, script, description, display_equation, enforcement FROM table_scripts WHERE table_definitions_id = $1 ORDER BY target_column",
                table_id,
            ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            if !rows.is_empty() {
                // The columns of the profile's own tables get new physical
                // names on import, so scripts travel in display names.
                let naming =
                    crate::script_support::naming::ScriptNaming::load(tx, schema_id, table_id)
                        .await?;
                for row in rows {
                    let script = naming.to_alias(&row.script)?;
                    scripts.push(ScriptDeclaration {
                        column: row.target_column,
                        display_equation: ScriptDeclaration::declared_equation(
                            row.display_equation.as_deref(),
                            &script,
                        ),
                        script,
                        description: row.description,
                        enforcement: common::blueprint::ScriptEnforcement::try_from(row.enforcement)
                            .map_err(crate::error::internal)?,
                    });
                }
            }
        }
        let customization = ModuleTableCustomization {
            module,
            table,
            columns,
            row_display_columns,
            validations,
            scripts,
        };
        if !customization.is_empty() {
            customizations.push(customization);
        }
    }
    Ok(customizations)
}

/// Lays a customization over an installed module table. Only what it names
/// changes; a column it names that the installed module no longer has is an
/// error naming that column.
pub(crate) async fn apply_customization(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    schema_id: i64,
    customization: &ModuleTableCustomization,
) -> Result<(), Status> {
    use crate::table_definition::operations::{
        set_column_form_visibility, set_column_option_aliases, set_column_presentation,
        set_column_required, set_row_display_columns,
    };
    use common::proto::kompress::table_definition::{
        ColumnPresentation, OptionValueAlias, SetColumnFormVisibilityRequest,
        SetColumnOptionAliasesRequest, SetColumnRequiredRequest,
    };
    validate_customization(customization)?;
    let table_id = customization_table(tx, schema_id, customization).await?;
    let columns = sqlx::query!(
        "SELECT physical_name, id, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL ORDER BY ordinal",
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .into_iter()
    .map(|column| (column.physical_name, column.id, column.display_name))
    .collect::<Vec<_>>();
    let ids = columns
        .iter()
        .map(|(physical, id, _)| (physical.clone(), *id))
        .collect::<std::collections::HashMap<_, _>>();
    if let Some(missing) = customization
        .physical_columns()
        .find(|physical| !ids.contains_key(*physical))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-extra-b6e2d4f19c03",
            &[("v0", format!("{}.{}", customization.table, missing))],
        ));
    }
    // Presentation takes every column in order; the ones the customization
    // does not rename keep their names and places.
    let renamed = customization
        .columns
        .values()
        .any(|column| column.alias.is_some());
    let presentation = columns
        .iter()
        .map(|(physical, id, display_name)| ColumnPresentation {
            column_id: *id,
            alias: customization
                .columns
                .get(physical)
                .and_then(|column| column.alias.clone())
                .unwrap_or_else(|| display_name.clone()),
        })
        .collect::<Vec<_>>();
    if renamed {
        let expected = table_revision(tx, table_id).await?;
        set_column_presentation::execute_set_column_presentation(
            tx,
            profile,
            &customization.table,
            expected,
            presentation,
            None,
        )
        .await?;
    }
    for (physical, column) in &customization.columns {
        if let Some(required) = column.required {
            let expected = table_revision(tx, table_id).await?;
            set_column_required::execute_set_column_required(
                tx,
                SetColumnRequiredRequest {
                    profile_name: profile.into(),
                    table_name: customization.table.clone(),
                    column_id: ids[physical],
                    expected_row_version: expected,
                    required,
                },
                crate::table_validation::repo::RequiredSettingSource::User,
            )
            .await?;
        }
    }
    for validation in &customization.validations {
        restore_validation_changes(tx, table_id, &validation.column, validation).await?;
    }
    if let Some(display) = &customization.row_display_columns {
        crate::catalog::shared::features::require(
            &mut **tx,
            table_id,
            common::proto::kompress::table_definition::CatalogFeature::RowDisplayColumns,
        )
        .await?;
        set_row_display_columns::store_row_display_columns(tx, table_id, display.clone(), false)
            .await?;
    }
    for (physical, column) in &customization.columns {
        if let Some(hidden_from_forms) = column.hidden_from_forms {
            let expected = table_revision(tx, table_id).await?;
            set_column_form_visibility::execute_set_column_form_visibility(
                tx,
                SetColumnFormVisibilityRequest {
                    profile_name: profile.into(),
                    table_name: customization.table.clone(),
                    column_id: ids[physical],
                    expected_row_version: expected,
                    hidden_from_forms,
                },
            )
            .await?;
        }
        if !column.option_aliases.is_empty() {
            let expected = table_revision(tx, table_id).await?;
            set_column_option_aliases::execute_set_column_option_aliases(
                tx,
                SetColumnOptionAliasesRequest {
                    profile_name: profile.into(),
                    table_name: customization.table.clone(),
                    column_id: ids[physical],
                    expected_row_version: expected,
                    aliases: column
                        .option_aliases
                        .iter()
                        .map(|alias| OptionValueAlias {
                            value: alias.canonical_value.clone(),
                            alias: alias.display_alias.clone(),
                        })
                        .collect(),
                },
                None,
                set_column_option_aliases::OptionValueNaming::Stored,
            )
            .await?;
        }
    }
    Ok(())
}

/// Stores a customization's scripts, written in display names, once every
/// table they read exists and carries its names.
pub(crate) async fn store_customization_scripts(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    customization: &ModuleTableCustomization,
    changes: &mut crate::table_script::operations::post::ScriptChanges,
) -> Result<(), Status> {
    if customization.scripts.is_empty() {
        return Ok(());
    }
    let table_id = customization_table(tx, schema_id, customization).await?;
    let naming =
        crate::script_support::naming::ScriptNaming::load(tx, schema_id, table_id).await?;
    for script in &customization.scripts {
        crate::table_script::operations::post::store_table_script(
            tx,
            crate::table_script::operations::post::ScriptDefinition {
                table_definition_id: table_id,
                target_column: script.column.clone(),
                script: naming.to_stored(&script.script)?,
                description: script.description.clone(),
                display_equation: script.display_equation.clone(),
                enforcement: script.enforcement,
            },
            crate::table_script::operations::post::ScriptWritePolicy::RestoreMissing,
            changes,
        )
        .await?;
    }
    Ok(())
}

async fn customization_table(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    customization: &ModuleTableCustomization,
) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "SELECT definition.id FROM table_definitions definition
         JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.schema_id = $1 AND definition.table_name = $2 AND binding.owner_module = $3 AND definition.deleted = FALSE FOR UPDATE OF definition",
        schema_id, &customization.table, &customization.module,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-extra-a3ca8e714704", &[("v0", format!("{}", customization.table))]))
}

async fn table_revision(tx: &mut Transaction<'_, Postgres>, table_id: i64) -> Result<i64, Status> {
    crate::catalog::repo::tables::row_revision_by_id(&mut **tx, table_id)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)
}

/// Lays declared validation changes over the column's current validation.
pub(crate) async fn restore_validation_changes(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical: &str,
    validation: &ValidationDeclaration,
) -> Result<(), Status> {
    let row = sqlx::query!(
        r#"SELECT column_meta.field_type, definition.table_name, rule.config AS "config?"
         FROM table_definition_columns column_meta
         JOIN table_definitions definition ON definition.id = column_meta.table_definition_id
         LEFT JOIN table_validation_rules rule ON rule.table_def_id = column_meta.table_definition_id AND rule.data_key = column_meta.physical_name
         WHERE column_meta.table_definition_id = $1 AND column_meta.child_link_column_id IS NULL AND column_meta.physical_name = $2"#,
        table_id,
        physical,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
        .map_err(crate::error::internal)?;
    if validation.changes.contains_key("allowed_values") {
        crate::catalog::shared::option_aliases::require_declarable_options(
            &field_type, &row.table_name, &validation.column,
        )?;
    }
    let mut base = match row.config {
        Some(config) => {
            crate::table_validation::config::deserialize_field_validation(physical.to_owned(), config)
                .map_err(crate::error::internal)?
        }
        None => crate::table_validation::config::default_field_validation(
            physical.to_owned(),
            &field_type,
            false,
        ),
    };
    crate::table_validation::config::omit_program_options(&field_type, &mut base);
    // A changed requirement carries the intrinsic options' empty value with
    // it, as setting it directly does; export leaves that pairing implied.
    if let Some(required) = validation
        .changes
        .get("required")
        .and_then(serde_json::Value::as_bool)
        && !validation.changes.contains_key("allowed_values")
        && crate::capabilities::registry()
            .intrinsic_options(&field_type)
            .is_some()
        && let Some(allowed_values) = &mut base.allowed_values
    {
        allowed_values.allow_empty = !required;
    }
    let config =
        crate::table_validation::config::apply_field_validation_changes(&base, &validation.changes)?;
    crate::table_validation::repo::restore_field_validation(
        tx,
        table_id,
        physical,
        config,
        validation.locked,
        // A recorded requirement was set by the superadmin, and is replayed
        // as their change; without one the current requirement stays.
        if validation.changes.contains_key("required") {
            crate::table_validation::repo::RequiredSettingSource::User
        } else {
            crate::table_validation::repo::RequiredSettingSource::Unchanged
        },
    )
    .await
}
