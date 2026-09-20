use serde::{Deserialize, Serialize};
use tonic::Status;

pub use common::catalog_storage::{
    ColumnSpec, ColumnType, DeletionPolicy, HistoryPolicy, LinkSpec, NavigationPolicy,
    ProjectionSpec, RowScope, RowWritePolicy, StorageSpec,
};

#[derive(Clone, Debug)]
pub struct TableSpec {
    pub name: String,
    pub storage: StorageSpec,
    pub defaults: TableDefaults,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnDefaults {
    pub physical_name: String,
    pub display_name: String,
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_type: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDefaults {
    pub columns: Vec<ColumnDefaults>,
    /// Physical column names; public aliases are applied only to catalog metadata.
    pub row_display_columns: Vec<String>,
}

impl TableSpec {
    pub(crate) fn validate(&self) -> Result<(), Status> {
        use std::collections::HashSet;
        crate::table_definition::operations::post_table_definition::validate_table_identifier(
            &self.name, crate::table_definition::operations::post_table_definition::TableIdentifierKind::Reference { label: "Declared table" },
        )?;
        let identifier = |name: &str| {
            if name.is_empty() || name.len() > 63 || name.contains('\0') {
                Err(Status::invalid_argument("Invalid storage identifier"))
            } else {
                Ok(())
            }
        };
        identifier(&self.name)?;
        identifier(&self.storage.schema)?;
        identifier(&self.storage.relation)?;
        let mut physical = HashSet::new();
        for column in &self.storage.columns {
            identifier(&column.physical_name)?;
            if common::system_column::system_column_names().any(|name| name == column.physical_name)
                || !physical.insert(&column.physical_name)
            {
                return Err(Status::invalid_argument(
                    "Duplicate or reserved declared column",
                ));
            }
        }
        let mut defaults = HashSet::new();
        let mut aliases = crate::catalog::shared::row_data::ColumnNames::default();
        for column in &self.defaults.columns {
            crate::table_definition::operations::post_table_definition::validate_column_alias(&column.display_name)?;
            if !physical.contains(&column.physical_name)
                || !defaults.insert(&column.physical_name)
            {
                return Err(Status::invalid_argument("Invalid declared column defaults"));
            }
            if let Some(logical_type) = &column.logical_type {
                let storage = self.storage.columns.iter().find(|storage| storage.physical_name == column.physical_name)
                    .ok_or_else(|| Status::invalid_argument("Logical type target is not exposed"))?;
                let types = crate::column_types::registry::column_type_catalog();
                let declared = types.iter().find(|kind| kind.describes(logical_type))
                    .ok_or_else(|| Status::invalid_argument(format!("Unknown logical type '{logical_type}' for column '{}'", column.physical_name)))?;
                if declared.compound || declared.creation_only || declared.requires_currency
                    || declared.spelling != crate::column_types::registry::TypeSpelling::Bare
                    || matches!(declared.name, "phone" | "iban")
                    || self.storage.links.iter().any(|link| link.column == column.physical_name)
                {
                    return Err(Status::invalid_argument(format!(
                        "Logical type '{logical_type}' for column '{}' requires a separate structural declaration",
                        column.physical_name,
                    )));
                }
                let expected = declared.sql_type()?;
                let actual = crate::table_definition::models::map_field_type(storage.column_type.field_type())?;
                if storage.column_type.text_representation()
                    || expected.split('(').next() != actual.split('(').next()
                {
                    return Err(Status::invalid_argument(format!(
                        "Logical type '{logical_type}' is incompatible with {} storage for column '{}'",
                        storage.column_type.postgres_type(), column.physical_name,
                    )));
                }
            }
            aliases.insert(&column.display_name, &column.physical_name)
                .map_err(|_| Status::invalid_argument("Duplicate declared column alias"))?;
        }
        if defaults != physical {
            return Err(Status::invalid_argument("Every storage column requires module defaults"));
        }
        let mut link_columns = HashSet::new();
        let mut version_columns = HashSet::new();
        for link in &self.storage.links {
            identifier(&link.version_column)?;
            if !link_columns.insert(&link.column)
                || !version_columns.insert(&link.version_column)
                || physical.contains(&link.version_column)
                || common::system_column::is_system_column(&link.version_column)
                || matches!(&self.storage.row_scope, RowScope::Profile { column } if column == &link.version_column)
                || !self.storage.columns.iter().any(|column| column.physical_name == link.column && column.column_type == ColumnType::BigInt)
            {
                return Err(Status::invalid_argument("Invalid catalog link declaration"));
            }
            crate::table_definition::operations::post_table_definition::validate_table_identifier(
                &link.target_table, crate::table_definition::operations::post_table_definition::TableIdentifierKind::Reference { label: "Link target" },
            )?;
        }
        let mut outputs = HashSet::new();
        for projection in &self.storage.projections {
            identifier(&projection.source_column)?;
            if !self.storage.catalog_managed()
                || !outputs.insert(&projection.output_column)
                || !physical.contains(&projection.output_column)
                || !link_columns.contains(&projection.link_column)
            {
                return Err(Status::invalid_argument("Invalid catalog projection declaration"));
            }
        }
        for output in &outputs {
            let mut visited = HashSet::new();
            let mut current = output.as_str();
            while let Some(projection) = self.storage.projections.iter().find(|projection| projection.output_column == current) {
                if !visited.insert(current) {
                    return Err(Status::invalid_argument("Catalog projections contain a cycle"));
                }
                current = &projection.link_column;
            }
        }
        for name in &self.defaults.row_display_columns {
            if name != "id"
                && !physical.contains(name)
            {
                return Err(Status::invalid_argument(
                    "Row display column is not declared",
                ));
            }
        }
        if self.storage.catalog_managed()
            && self.storage.columns.iter().any(|column| column.column_type == ColumnType::TextArray)
        {
            return Err(Status::invalid_argument("Array storage columns can only be exposed read-only"));
        }
        if self.storage.catalog_managed()
            && (self.storage.history != HistoryPolicy::ManagedVersions
                || self.storage.deletion != DeletionPolicy::ManagedSoftDelete)
        {
            return Err(Status::invalid_argument("Catalog-managed storage requires managed versions and soft deletion"));
        }
        if let RowScope::Profile { column } = &self.storage.row_scope {
            if self.storage.catalog_managed()
                && (common::system_column::is_system_column(column)
                    || self.storage.columns.iter().any(|exposed| &exposed.physical_name == column))
            {
                return Err(Status::invalid_argument("Catalog-managed profile ownership requires an unexposed, non-system column"));
            }
            identifier(column)?;
            if self.storage.navigation == NavigationPolicy::Tracked {
                return Err(Status::invalid_argument(
                    "Scoped relations require direct navigation",
                ));
            }
        }
        if let Some(column) = &self.storage.created_at {
            identifier(column)?;
        }
        if self.storage.navigation == NavigationPolicy::Tracked
            && !self.storage.deletion.is_soft_delete()
        {
            return Err(Status::invalid_argument(
                "Tracked navigation requires soft-delete storage",
            ));
        }
        if self.storage.history == HistoryPolicy::ManagedVersions
            && (!self.storage.deletion.is_soft_delete()
                || self.storage.created_at.as_deref() != Some("created_at"))
        {
            return Err(Status::invalid_argument(
                "Managed history requires the standard deleted and created_at columns",
            ));
        }
        Ok(())
    }
}
