pub(crate) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use sqlx::{PgExecutor, Row};
use tonic::Status;

use super::schema_qualifier::qualified_table_name;
use crate::catalog::module_tables::table_spec::{
    HistoryPolicy, NavigationPolicy, RowScope, StorageSpec,
};

#[derive(Clone, Debug)]
pub struct TableSource {
    pub schema_id: i64,
    pub schema: String,
    pub relation: String,
    pub storage: Option<StorageSpec>,
    pub lookup: Option<String>,
}

pub async fn load(executor: impl PgExecutor<'_>, table_id: i64) -> Result<TableSource, Status> {
    let row = sqlx::query(
        "SELECT definition.schema_id, owner.name AS schema_name, definition.table_name, binding.storage,
                EXISTS (SELECT 1 FROM table_definition_link_projections p JOIN table_definition_columns c ON c.id = p.output_column_id WHERE c.table_definition_id = definition.id) AS lookup
         FROM table_definitions definition
         JOIN schemas owner ON owner.id = definition.schema_id
         LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
    )
    .bind(table_id)
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let mut source = from_metadata(
        row.try_get("schema_id").map_err(crate::error::internal)?,
        row.try_get("schema_name").map_err(crate::error::internal)?,
        row.try_get("table_name").map_err(crate::error::internal)?,
        row.try_get("storage").map_err(crate::error::internal)?,
    )?;
    source.lookup = row.try_get::<bool, _>("lookup").map_err(crate::error::internal)?
        .then(|| crate::table_definition::operations::link_lookup::view_name(table_id));
    Ok(source)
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
        lookup: None,
    })
}

impl TableSource {
    pub(crate) fn snapshot_sql(&self, snapshot: &str) -> String {
        match &self.lookup {
            Some(lookup) => format!("{}({snapshot})", qualified_table_name(&self.schema, lookup)),
            None => format!("jsonb_populate_record(NULL::{}, {snapshot})", self.physical_relation()),
        }
    }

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
        self.storage
            .as_ref()
            .is_some_and(|storage| storage.catalog_managed())
    }

    pub(crate) fn owner_column(&self) -> Option<&str> {
        match self.storage.as_ref().map(|storage| &storage.row_scope) {
            Some(RowScope::Profile { column }) => Some(column),
            _ => None,
        }
    }

    pub(crate) fn validate_input(
        &self,
        data: &super::row_data::PhysicalRow<super::cell::Cell>,
        names: &super::row_data::ColumnNames,
    ) -> Result<(), Status> {
        use crate::catalog::module_tables::table_spec::ColumnType;
        let Some(storage) = &self.storage else {
            return Ok(());
        };
        for column in &storage.columns {
            let Some(super::cell::Cell::Text(value)) = data.get(&column.physical_name) else {
                continue;
            };
            let valid = match column.column_type {
                ColumnType::Uuid => uuid::Uuid::parse_str(value).is_ok(),
                ColumnType::Json => serde_json::from_str::<serde_json::Value>(value).is_ok(),
                _ => true,
            };
            if !valid {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-6bd94d961520",
                    &[
                        ("v0", format!("{}", column.column_type.postgres_type())),
                        ("v1", format!("{}", names.alias(&column.physical_name)?)),
                    ],
                ));
            }
        }
        Ok(())
    }

    fn column_type(
        &self,
        column: &str,
    ) -> Option<crate::catalog::module_tables::table_spec::ColumnType> {
        self.storage
            .as_ref()?
            .columns
            .iter()
            .find(|item| item.physical_name == column)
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
        if let Some(lookup) = &self.lookup {
            if let Some(storage) = &self.storage {
                let mut storage = storage.clone();
                storage.schema = self.schema.clone();
                storage.relation = lookup.clone();
                return storage.read_sql(self.schema_id);
            }
            return qualified_table_name(&self.schema, lookup);
        }
        match &self.storage {
            Some(storage) => storage.read_sql(self.schema_id),
            None => self.physical_relation(),
        }
    }
}

/// Preserve exact top-level JSON numbers before serde_json can decode them as floats.
pub(crate) fn exact_row_json(expression: &str) -> String {
    format!(
        "(SELECT jsonb_object_agg(field.key, CASE WHEN jsonb_typeof(field.value) = 'number' \
             THEN to_jsonb(field.value::TEXT) ELSE field.value END) FROM jsonb_each({expression}) field)"
    )
}
