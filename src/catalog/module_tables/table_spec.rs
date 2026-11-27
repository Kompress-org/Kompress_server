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
    pub hidden_from_forms: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logical_type: Option<common::field_type::FieldType>,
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
                Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-12b25458db73",
                ))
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
            if crate::tables_data::row_locks::system_column_names().any(|name| name == column.physical_name)
                || !physical.insert(&column.physical_name)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-3f7021ac5eaa",
                ));
            }
        }
        let mut defaults = HashSet::new();
        let mut aliases = crate::catalog::shared::row_data::ColumnNames::default();
        for column in &self.defaults.columns {
            crate::table_definition::operations::post_table_definition::validate_column_alias(
                &column.display_name,
            )?;
            if !physical.contains(&column.physical_name) || !defaults.insert(&column.physical_name)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-9fd64a1919ff",
                ));
            }
            if column.hidden_from_forms
                && (column.required || self.defaults.row_display_columns.contains(&column.physical_name))
            {
                return Err(Status::invalid_argument("Hidden columns cannot be required or row display columns"));
            }
            if let Some(logical_type) = &column.logical_type {
                let storage = self
                    .storage
                    .columns
                    .iter()
                    .find(|storage| storage.physical_name == column.physical_name)
                    .ok_or_else(|| {
                        crate::i18n::status(tonic::Code::InvalidArgument, "server-4680ab41fcdf")
                    })?;
                let types = crate::column_types::registry::column_type_catalog();
                let declared = types
                    .iter()
                    .find(|kind| kind.describes(logical_type))
                    .ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-7ac23105a48f",
                            &[
                                ("v0", format!("{}", logical_type)),
                                ("v1", format!("{}", column.physical_name)),
                            ],
                        )
                    })?;
                if declared.compound
                    || declared.creation_only
                    || declared.requires_currency
                    || declared.takes_table()
                    || matches!(declared.kind, common::field_type::FieldType::Phone | common::field_type::FieldType::Iban)
                    || self
                        .storage
                        .links
                        .iter()
                        .any(|link| link.column == column.physical_name)
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-0f909710377b",
                        &[
                            ("v0", format!("{}", logical_type)),
                            ("v1", format!("{}", column.physical_name)),
                        ],
                    ));
                }
                let expected = declared.sql_type()?;
                let actual = crate::table_definition::models::field_type_sql(
                    &storage_field_type(storage.column_type)?,
                ).ok_or_else(|| crate::error::internal("Storage type has no SQL mapping"))?;
                if storage.column_type.text_representation()
                    || expected.split('(').next() != actual.split('(').next()
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-3ad18f779fbb",
                        &[
                            ("v0", format!("{}", logical_type)),
                            ("v1", format!("{}", storage.column_type.postgres_type())),
                            ("v2", format!("{}", column.physical_name)),
                        ],
                    ));
                }
            }
            aliases
                .insert(&column.display_name, &column.physical_name)
                .map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-dbee157131b3")
                })?;
        }
        if defaults != physical {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d4dcb0227639",
            ));
        }
        let mut link_columns = HashSet::new();
        let mut version_columns = HashSet::new();
        for link in &self.storage.links {
            identifier(&link.version_column)?;
            if !link_columns.insert(&link.column)
                || !version_columns.insert(&link.version_column)
                || physical.contains(&link.version_column)
                || crate::tables_data::row_locks::is_system_column(&link.version_column)
                || matches!(&self.storage.row_scope, RowScope::Profile { column } if column == &link.version_column)
                || !self.storage.columns.iter().any(|column| {
                    column.physical_name == link.column && column.column_type == ColumnType::BigInt
                })
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-259ecf7c01d6",
                ));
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
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-8e8cf0d7c0c9",
                ));
            }
        }
        for output in &outputs {
            let mut visited = HashSet::new();
            let mut current = output.as_str();
            while let Some(projection) = self
                .storage
                .projections
                .iter()
                .find(|projection| projection.output_column == current)
            {
                if !visited.insert(current) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-bc15489bc549",
                    ));
                }
                current = &projection.link_column;
            }
        }
        for name in &self.defaults.row_display_columns {
            if name != "id" && !physical.contains(name) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-f07a76b0bde1",
                ));
            }
        }
        if self.storage.catalog_managed()
            && self
                .storage
                .columns
                .iter()
                .any(|column| column.column_type == ColumnType::TextArray)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-30147f59f1e1",
            ));
        }
        if self.storage.catalog_managed()
            && (self.storage.history != HistoryPolicy::ManagedVersions
                || self.storage.deletion != DeletionPolicy::ManagedSoftDelete)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e95e08d0b855",
            ));
        }
        if let RowScope::Profile { column } = &self.storage.row_scope {
            if self.storage.catalog_managed()
                && (crate::tables_data::row_locks::is_system_column(column)
                    || self
                        .storage
                        .columns
                        .iter()
                        .any(|exposed| &exposed.physical_name == column))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-8f4b7c119170",
                ));
            }
            identifier(column)?;
            if self.storage.navigation == NavigationPolicy::Tracked {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-7b15bfb3dc1b",
                ));
            }
        }
        if let Some(column) = &self.storage.created_at {
            identifier(column)?;
        }
        if self.storage.navigation == NavigationPolicy::Tracked
            && !self.storage.deletion.is_soft_delete()
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-76bc4521d75c",
            ));
        }
        if self.storage.history == HistoryPolicy::ManagedVersions
            && (!self.storage.deletion.is_soft_delete()
                || self.storage.created_at.as_deref() != Some("created_at"))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-cc638fce7c40",
            ));
        }
        Ok(())
    }
}

pub(crate) fn storage_field_type(kind: ColumnType) -> Result<common::field_type::FieldType, Status> {
    use common::field_type::{FieldPrecision, FieldType};
    Ok(match kind {
        ColumnType::BigInt => FieldType::BigInt,
        ColumnType::Integer | ColumnType::SmallInt => FieldType::Int,
        ColumnType::Numeric => FieldType::Numeric,
        ColumnType::Date => FieldType::Date,
        ColumnType::Boolean => FieldType::Boolean,
        ColumnType::Timestamp => FieldType::Instant(
            FieldPrecision::new(6)
                .ok_or_else(|| crate::error::internal("Invalid timestamp precision"))?,
        ),
        ColumnType::Text | ColumnType::TextArray | ColumnType::Uuid | ColumnType::Json => FieldType::Text,
    })
}
