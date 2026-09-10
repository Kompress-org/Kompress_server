use serde::{Deserialize, Serialize};
use tonic::Status;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    BigInt,
    Integer,
    Numeric,
    Date,
    TextArray,
    Boolean,
    Text,
    Uuid,
    Timestamp,
    Json,
}

impl ColumnType {
    pub(crate) fn from_postgres_type(kind: &str) -> Option<Self> {
        match kind {
            "int8" => Some(Self::BigInt),
            "int4" => Some(Self::Integer),
            "numeric" => Some(Self::Numeric),
            "date" => Some(Self::Date),
            "_text" => Some(Self::TextArray),
            "bool" => Some(Self::Boolean),
            "text" => Some(Self::Text),
            "uuid" => Some(Self::Uuid),
            "timestamptz" => Some(Self::Timestamp),
            "jsonb" => Some(Self::Json),
            _ => None,
        }
    }

    pub(crate) fn text_representation(self) -> bool {
        matches!(self, Self::Uuid | Self::Json | Self::TextArray)
    }

    pub fn field_type(self) -> &'static str {
        match self {
            Self::BigInt => "BIGINT",
            Self::Integer => "INT",
            Self::Numeric => "NUMERIC",
            Self::Date => "DATE",
            Self::TextArray => "TEXT",
            Self::Boolean => "BOOLEAN",
            Self::Text => "TEXT",
            Self::Uuid => "TEXT",
            Self::Timestamp => "instant(6)",
            Self::Json => "TEXT",
        }
    }

    pub(crate) fn postgres_type(self) -> &'static str {
        match self {
            Self::BigInt => "int8",
            Self::Integer => "int4",
            Self::Numeric => "numeric",
            Self::Date => "date",
            Self::TextArray => "_text",
            Self::Boolean => "bool",
            Self::Text => "text",
            Self::Uuid => "uuid",
            Self::Timestamp => "timestamptz",
            Self::Json => "jsonb",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnSpec {
    pub physical_name: String,
    pub column_type: ColumnType,
    pub not_null: bool,
}

impl ColumnSpec {
    pub fn new(name: &str, column_type: ColumnType) -> Self {
        Self {
            physical_name: name.into(),
            column_type,
            not_null: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionPolicy {
    None,
    SoftDelete,
    ManagedSoftDelete,
}

impl DeletionPolicy {
    pub fn is_soft_delete(self) -> bool {
        matches!(self, Self::SoftDelete | Self::ManagedSoftDelete)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPolicy {
    CurrentOnly,
    ManagedVersions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NavigationPolicy {
    Direct,
    Tracked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RowScope {
    All,
    Profile { column: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RowWritePolicy {
    Module,
    Catalog,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkSpec {
    pub column: String,
    pub target_table: String,
    pub version_column: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSpec {
    pub output_column: String,
    pub link_column: String,
    pub source_column: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSpec {
    pub schema: String,
    pub relation: String,
    pub columns: Vec<ColumnSpec>,
    pub row_scope: RowScope,
    pub row_writes: RowWritePolicy,
    pub links: Vec<LinkSpec>,
    pub projections: Vec<ProjectionSpec>,
    pub deletion: DeletionPolicy,
    pub history: HistoryPolicy,
    pub navigation: NavigationPolicy,
    pub created_at: Option<String>,
}

impl StorageSpec {
    pub fn catalog_managed(&self) -> bool {
        self.row_writes == RowWritePolicy::Catalog
    }
}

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
            if common::system_column::is_system_column(&column.physical_name)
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
            let canonical = common::alias::canonical_alias(&column.display_name);
            if canonical.is_empty() || canonical.starts_with("__registration_")
                || common::system_column::is_system_column(&canonical)
                || !physical.contains(&column.physical_name)
                || !defaults.insert(&column.physical_name)
            {
                return Err(Status::invalid_argument("Invalid declared column defaults"));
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
