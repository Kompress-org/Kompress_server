use sqlx::{PgExecutor, Row};
use tonic::Status;

use super::schema_qualifier::qualified_table_name;
use crate::catalog::module_tables::table_spec::{DeletionPolicy, HistoryPolicy, NavigationPolicy, RowScope, StorageSpec};

#[derive(Clone, Debug)]
pub struct TableSource {
    pub schema_id: i64,
    pub schema: String,
    pub relation: String,
    pub storage: Option<StorageSpec>,
}

pub async fn load(executor: impl PgExecutor<'_>, table_id: i64) -> Result<TableSource, Status> {
    let row = sqlx::query(
        "SELECT definition.schema_id, owner.name AS schema_name, definition.table_name, binding.storage
         FROM table_definitions definition
         JOIN schemas owner ON owner.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
    )
    .bind(table_id)
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| Status::not_found("Table not found"))?;
    from_metadata(
        row.try_get("schema_id").map_err(crate::error::internal)?,
        row.try_get("schema_name").map_err(crate::error::internal)?,
        row.try_get("table_name").map_err(crate::error::internal)?,
        row.try_get("storage").map_err(crate::error::internal)?,
    )
}

pub(crate) fn from_metadata(
    schema_id: i64,
    schema: String,
    relation: String,
    storage: Option<serde_json::Value>,
) -> Result<TableSource, Status> {
    let storage = storage
        .map(serde_json::from_value::<StorageSpec>)
        .transpose()
        .map_err(crate::error::internal)?;
    Ok(TableSource {
        schema_id,
        schema,
        relation,
        storage,
    })
}

impl TableSource {
    pub fn physical_relation(&self) -> String {
        match &self.storage {
            Some(storage) => qualified_table_name(&storage.schema, &storage.relation),
            None => qualified_table_name(&self.schema, &self.relation),
        }
    }

    pub(crate) fn scope_predicate(&self) -> String {
        match self.storage.as_ref().map(|storage| &storage.row_scope) {
            Some(RowScope::Profile { column }) => format!("{} = {}", quote(column), self.schema_id),
            _ => "TRUE".into(),
        }
    }

    pub(crate) fn catalog_managed(&self) -> bool {
        self.storage.as_ref().is_some_and(|storage| storage.catalog_managed())
    }

    pub(crate) fn owner_column(&self) -> Option<&str> {
        match self.storage.as_ref().map(|storage| &storage.row_scope) {
            Some(RowScope::Profile { column }) => Some(column),
            _ => None,
        }
    }

    pub(crate) fn validate_input(
        &self,
        data: &super::row_data::PhysicalRow<prost_types::Value>,
        names: &super::row_data::ColumnNames,
    ) -> Result<(), Status> {
        use crate::catalog::module_tables::table_spec::ColumnType;
        let Some(storage) = &self.storage else { return Ok(()) };
        for column in &storage.columns {
            let Some(prost_types::value::Kind::StringValue(value)) = data.get(&column.physical_name).and_then(|value| value.kind.as_ref()) else { continue };
            let valid = match column.column_type {
                ColumnType::Uuid => uuid::Uuid::parse_str(value).is_ok(),
                ColumnType::Json => serde_json::from_str::<serde_json::Value>(value).is_ok(),
                _ => true,
            };
            if !valid {
                return Err(Status::invalid_argument(format!("Invalid {} value for column '{}'", column.column_type.postgres_type(), names.alias(&column.physical_name)?)));
            }
        }
        Ok(())
    }

    fn column_type(&self, column: &str) -> Option<crate::catalog::module_tables::table_spec::ColumnType> {
        self.storage.as_ref()?.columns.iter().find(|item| item.physical_name == column)
            .map(|item| item.column_type)
    }

    pub(crate) fn write_parameter(&self, column: &str, index: usize) -> String {
        use crate::catalog::module_tables::table_spec::ColumnType;
        match self.column_type(column) {
            Some(ColumnType::Uuid) => format!("(${index}::TEXT)::UUID"),
            Some(ColumnType::Json) => format!("(${index}::TEXT)::JSONB"),
            _ => format!("${index}"),
        }
    }

    pub(crate) fn projection_parameter(&self, column: &str, index: usize, sql_type: &str) -> String {
        use crate::catalog::module_tables::table_spec::ColumnType;
        match self.column_type(column) {
            Some(ColumnType::Uuid | ColumnType::Json) => self.write_parameter(column, index),
            _ => format!("(${index}::TEXT)::{sql_type}"),
        }
    }

    pub fn history(&self) -> HistoryPolicy {
        self.storage
            .as_ref()
            .map_or(HistoryPolicy::ManagedVersions, |storage| storage.history)
    }

    pub fn navigation(&self) -> NavigationPolicy {
        self.storage
            .as_ref()
            .map_or(NavigationPolicy::Tracked, |storage| storage.navigation)
    }

    /// A SELECT source, never a mutation target. The projection and ownership
    /// predicate stay inside the relation when a caller adds joins or OR terms.
    pub fn read_sql(&self) -> String {
        let Some(storage) = &self.storage else {
            return self.physical_relation();
        };
        let mut columns = vec!["id".to_string()];
        columns.extend(storage.columns.iter().map(|column| {
            let name = quote(&column.physical_name);
            if column.column_type.text_representation() {
                format!("{name}::TEXT AS {name}")
            } else {
                name
            }
        }));
        columns.extend(storage.links.iter().map(|link| quote(&link.version_column)));
        columns.push(match storage.deletion {
            DeletionPolicy::None => "FALSE AS deleted".into(),
            DeletionPolicy::SoftDelete | DeletionPolicy::ManagedSoftDelete => "deleted".into(),
        });
        match storage.history {
            HistoryPolicy::CurrentOnly => columns.extend([
                "1::BIGINT AS version".into(),
                if storage.deletion == DeletionPolicy::ManagedSoftDelete {
                    "row_revision".into()
                } else { "1::BIGINT AS row_revision".into() },
            ]),
            HistoryPolicy::ManagedVersions => {
                columns.extend(["version".into(), "row_revision".into()])
            }
        }
        columns.push(match &storage.created_at {
            Some(column) => format!("{} AS created_at", quote(column)),
            None => "NULL::TIMESTAMPTZ AS created_at".into(),
        });
        let predicate = match &storage.row_scope {
            RowScope::All => String::new(),
            RowScope::Profile { column } => {
                format!(" WHERE {} = {}", quote(column), self.schema_id)
            }
        };
        format!(
            "(SELECT {} FROM {}{predicate})",
            columns.join(", "),
            self.physical_relation()
        )
    }
}

pub(crate) fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
