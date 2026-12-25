pub(crate) use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use sqlx::PgExecutor;
use std::collections::HashMap;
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
    pub(crate) link_paths: Option<super::link_paths::CompiledSource>,
}

pub async fn load(executor: impl PgExecutor<'_>, table_id: i64) -> Result<TableSource, Status> {
    super::link_paths::load(executor, table_id, false, None).await
}

/// Loads table identity and module storage metadata without compiling link paths.
/// Use only when the caller reads `physical_relation()`, `scope_predicate()`,
/// `history()`, `has_retirement_columns()`, or `storage` and never needs
/// virtual linked columns via `read_sql()` / `snapshot_sql()`.
pub(crate) async fn load_physical(
    executor: impl PgExecutor<'_>,
    table_id: i64,
) -> Result<TableSource, Status> {
    let row = sqlx::query!(
        r#"SELECT t.schema_id, s.name AS schema_name, t.table_name, b.storage AS "storage?"
           FROM table_definitions t
           JOIN schemas s ON s.id = t.schema_id
           LEFT JOIN table_storage_bindings b ON b.table_definition_id = t.id
           WHERE t.id = $1"#,
        table_id,
    )
    .fetch_optional(executor)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    from_metadata(row.schema_id, row.schema_name, row.table_name, row.storage)
}

/// Each table's declared storage in one query, without compiling the link
/// paths [`load`] builds. A table without declared storage has no entry.
pub(crate) async fn load_storage_by_table(
    executor: impl PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<i64, StorageSpec>, Status> {
    let rows = crate::catalog::repo::storage_bindings::storage_by_tables(executor, table_ids)
        .await
        .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let table_id = row.table_definition_id;
            serde_json::from_value::<StorageSpec>(row.storage)
                .map(|storage| (table_id, storage))
                .map_err(crate::error::internal)
        })
        .collect()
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
        link_paths: None,
    })
}

impl TableSource {
    pub(crate) fn snapshot_sql(&self, snapshot: &str) -> String {
        match &self.link_paths {
            Some(paths) => paths.snapshot_sql(snapshot),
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

    pub(crate) fn has_retirement_columns(&self) -> bool {
        self.storage.as_ref().is_none_or(|storage| {
            storage.history == HistoryPolicy::ManagedVersions
                || storage.deletion == crate::catalog::module_tables::table_spec::DeletionPolicy::ManagedSoftDelete
        })
    }

    pub fn navigation(&self) -> NavigationPolicy {
        self.storage
            .as_ref()
            .map_or(NavigationPolicy::Tracked, |storage| storage.navigation)
    }

    /// A SELECT source, never a mutation target. The projection and ownership
    /// predicate stay inside the relation when a caller adds joins or OR terms.
    pub fn read_sql(&self) -> String {
        if let Some(paths) = &self.link_paths { return paths.live.clone(); }
        match &self.storage {
            Some(storage) => storage.read_sql(self.schema_id),
            None => self.physical_relation(),
        }
    }

    /// [`read_sql`](Self::read_sql) with each overridable linked value's stored
    /// override and copied value apart; `None` when the table has none.
    pub(crate) fn overrides_sql(&self) -> Option<&str> {
        self.link_paths.as_ref()?.overrides.as_deref()
    }
}

/// Preserve exact top-level JSON numbers before serde_json can decode them as floats.
pub(crate) fn exact_row_json(expression: &str) -> String {
    format!(
        "(SELECT jsonb_object_agg(field.key, CASE WHEN jsonb_typeof(field.value) = 'number' \
             THEN to_jsonb(field.value::TEXT) ELSE field.value END) FROM jsonb_each({expression}) field)"
    )
}
