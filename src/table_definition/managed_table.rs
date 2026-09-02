use common::proto::komp_ac::table_definition::{ColumnDefinition, MoneyRounding};
use common::system_column::{LEADING_SYSTEM_COLUMNS, ROW_VERSION_COLUMN, TRAILING_SYSTEM_COLUMNS};
use sqlx::{Postgres, Transaction};
use std::collections::HashMap;
use tonic::Status;

use crate::catalog::object_naming::{
    column_index_name, foreign_key_index_name, foreign_key_name, required_constraint_name,
};
use crate::table_definition::models::{
    LINK_SQL_TYPE, TRANSFER_SOURCE_PERIOD_COLUMN, TRANSFER_TARGET_PERIOD_COLUMN, map_field_type,
};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ManagedTableKind {
    Dynamic,
    System,
}

impl ManagedTableKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Dynamic => "dynamic",
            Self::System => "system",
        }
    }
}

#[derive(Debug)]
pub(crate) struct ManagedColumnDefinition {
    pub(crate) ordinal: i32,
    pub(crate) display_name: String,
    pub(crate) physical_name: String,
    pub(crate) field_type: String,
    pub(crate) rounding: MoneyRounding,
    pub(crate) currency: Option<String>,
    pub(crate) required: bool,
    pub(crate) quantity_ledger: bool,
    pub(crate) boolean_ledger: i32,
    /// Where a generated column came from: the display name of the column that
    /// generated it, and what it is to that column.
    ///
    /// The display name is what the caller knows; it is stored as the parent's
    /// *physical* column, which is the only name that never changes. Resolving
    /// one to the other is [`create_managed_table`]'s job, since it is what
    /// assigns the physical names.
    pub(crate) generated_from_display_name: Option<String>,
    pub(crate) generated_role: Option<&'static str>,
}

#[derive(Debug)]
pub(crate) struct ManagedTableDefinition {
    pub(crate) schema_id: i64,
    pub(crate) global: bool,
    pub(crate) profile_name: String,
    pub(crate) table_name: String,
    pub(crate) stored_columns: Vec<ColumnDefinition>,
    pub(crate) columns: Vec<ManagedColumnDefinition>,
    pub(crate) indexes: Vec<String>,
    /// Linked table id and the column naming the link. The name matches the
    /// LINK column in `columns` that carries it.
    pub(crate) links: Vec<(i64, String)>,
    pub(crate) accounting_transfer: bool,
    pub(crate) row_display_columns: Vec<String>,
    pub(crate) table_kind: ManagedTableKind,
}

#[derive(Debug)]
pub(crate) struct CreatedManagedTable {
    pub(crate) table_definition_id: i64,
    pub(crate) create_sql: String,
    pub(crate) index_sql: Vec<String>,
}

pub(crate) struct ManagedSystemDdl {
    pub(crate) leading_columns: Vec<String>,
    pub(crate) trailing_columns: Vec<String>,
    pub(crate) post_create_statements: Vec<String>,
    pub(crate) index_statements: Vec<String>,
}

pub(crate) fn link_version_column_name(link_physical_name: &str) -> String {
    format!("{link_physical_name}_version")
}

pub(crate) fn managed_system_ddl(
    profile_name: &str,
    table_name: &str,
) -> ManagedSystemDdl {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    let mut leading_columns = LEADING_SYSTEM_COLUMNS
        .iter()
        .map(|column| column.definition.to_string())
        .collect::<Vec<_>>();
    leading_columns.push(format!(
        "{} BIGINT NOT NULL DEFAULT 1",
        quote_identifier(ROW_VERSION_COLUMN),
    ));

    ManagedSystemDdl {
        leading_columns,
        trailing_columns: TRAILING_SYSTEM_COLUMNS
            .iter()
            .map(|column| column.definition.to_string())
            .collect(),
        post_create_statements: vec![format!(
            "CREATE TRIGGER bump_row_revision BEFORE UPDATE ON {} FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()",
            qualified_table
        )],
        index_statements: Vec::new(),
    }
}

pub(crate) fn navigation_index_sql(
    profile_name: &str,
    table_name: &str,
    table_definition_id: i64,
) -> [String; 2] {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    [
        format!(
            "CREATE INDEX {} ON {} (id) WHERE deleted = FALSE",
            quote_identifier(&format!("idx_nav_visible_{table_definition_id}")),
            qualified_table
        ),
        format!(
            "CREATE TRIGGER track_table_navigation_visibility \
             AFTER INSERT OR DELETE OR UPDATE OF deleted ON {} \
             FOR EACH ROW EXECUTE FUNCTION public.track_table_navigation_visibility('{}')",
            qualified_table,
            table_definition_id
        ),
    ]
}

/// Builds the database invariant shared by every unique value on a soft-deletable table:
/// deleted rows retain their data without occupying the active uniqueness namespace.
pub(crate) fn active_unique_index_sql(
    index_name: &str,
    profile_name: &str,
    table_name: &str,
    physical_columns: &[&str],
    additional_predicate: Option<&str>,
) -> String {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    let columns = physical_columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let predicate = match additional_predicate {
        Some(predicate) => format!("deleted = FALSE AND ({predicate})"),
        None => "deleted = FALSE".to_string(),
    };
    format!(
        "CREATE UNIQUE INDEX {} ON {} ({}) WHERE {}",
        quote_identifier(index_name),
        qualified_table,
        columns,
        predicate
    )
}

/// Builds the database invariant for a required value on a soft-deletable table.
/// Deleted rows retain their data but no longer need to satisfy requiredness.
pub(crate) fn active_required_constraint_clause(
    physical_name: &str,
    field_type: &str,
) -> Result<String, Status> {
    let column = quote_identifier(physical_name);
    let present = if map_field_type(field_type)? == "TEXT" {
        format!("{column} IS NOT NULL AND {column} <> ''")
    } else {
        format!("{column} IS NOT NULL")
    };
    Ok(format!(
        "CONSTRAINT {} CHECK (deleted = TRUE OR ({}))",
        quote_identifier(&required_constraint_name(physical_name)),
        present,
    ))
}

pub(crate) async fn create_managed_table(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<CreatedManagedTable, Status> {
    let (create_sql, index_sql, post_create_sql) = generate_table_sql(tx, definition).await?;
    let stored_columns_json = serde_json::to_value(&definition.stored_columns)
        .map_err(|error| crate::error::internal(format!("Failed to serialize columns: {error}")))?;
    let stored_indexes_json = serde_json::to_value(&definition.indexes)
        .map_err(|error| crate::error::internal(format!("Failed to serialize indexes: {error}")))?;

    let table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"INSERT INTO table_definitions
           (schema_id, table_name, columns, indexes, table_kind, row_display_columns, is_global)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           RETURNING id"#,
    )
    .bind(definition.schema_id)
    .bind(&definition.table_name)
    .bind(stored_columns_json)
    .bind(stored_indexes_json)
    .bind(definition.table_kind.as_str())
    .bind(&definition.row_display_columns)
    .bind(definition.global)
    .fetch_one(&mut **tx)
    .await
    .map_err(|error| {
        if error.as_database_error().is_some_and(|database_error| {
            database_error.constraint() == Some("idx_table_definitions_schema_table")
        }) {
            return Status::already_exists("Table already exists in this profile");
        }
        crate::error::internal(format!("Database error: {error}"))
    })?;

    // A generated column stores its parent by physical column, so the parent's
    // physical name has to be known before any row is written. Every column in
    // this table has one already -- they are assigned before this runs.
    let physical_by_display = definition
        .columns
        .iter()
        .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
        .collect::<HashMap<_, _>>();

    let mut column_ids = HashMap::new();
    for column in &definition.columns {
        let generated_from_physical_column = match &column.generated_from_display_name {
            Some(parent) => Some(physical_by_display.get(parent.as_str()).copied().ok_or_else(
                || {
                    crate::error::internal(format!(
                        "Column '{}' is generated from '{parent}', which this table does not have",
                        column.display_name
                    ))
                },
            )?),
            None => None,
        };
        let column_id = sqlx::query_scalar::<_, i64>(
            r#"INSERT INTO table_definition_columns (
                   table_definition_id, ordinal, physical_name, display_name, canonical_display_name,
                   field_type, rounding, currency,
                   generated_from_physical_column, generated_role
               ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
               RETURNING id"#,
        )
        .bind(table_definition_id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(common::alias::canonical_alias(&column.display_name))
        .bind(&column.field_type)
        .bind(match column.rounding {
            MoneyRounding::None => "none",
            MoneyRounding::HalfUp => "half_up",
        })
        .bind(&column.currency)
        .bind(generated_from_physical_column)
        .bind(column.generated_role)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to save column mapping: {error}")))?;
        column_ids.insert(column.display_name.clone(), column_id);
    }

    for column in &definition.columns {
        let validation = default_field_validation(
            column.physical_name.clone(),
            &column.field_type,
            column.required,
        );
        let default_config = serialize_field_validation(&validation)?;
        sqlx::query(
            r#"INSERT INTO table_validation_rules (table_def_id, data_key, config)
               VALUES ($1, $2, $3)
               ON CONFLICT (table_def_id, data_key) DO NOTHING"#,
        )
        .bind(table_definition_id)
        .bind(&column.physical_name)
        .bind(default_config)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to insert default validation rule for column {}: {error}",
                column.display_name
            ))
        })?;
    }

    for (linked_id, link_name) in &definition.links {
        let column_id = column_ids.get(link_name).ok_or_else(|| {
            crate::error::internal(format!("Link '{link_name}' has no column of its own"))
        })?;
        let physical_name = definition.columns.iter()
            .find(|column| &column.display_name == link_name)
            .map(|column| column.physical_name.as_str())
            .ok_or_else(|| crate::error::internal(format!("Link '{link_name}' has no physical column")))?;
        sqlx::query(
            r#"INSERT INTO table_definition_links
               (column_id, source_table_id, linked_table_id, version_column_name)
               VALUES ($1, $2, $3, $4)"#,
        )
        .bind(column_id)
        .bind(table_definition_id)
        .bind(linked_id)
        .bind(link_version_column_name(physical_name))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to save link: {error}")))?;
    }

    let create_schema_sql = format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        quote_identifier(&definition.profile_name)
    );
    sqlx::query(sqlx::AssertSqlSafe(create_schema_sql))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Schema creation failed: {error}")))?;
    sqlx::query(sqlx::AssertSqlSafe(create_sql.clone()))
        .execute(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Table creation failed: {error}")))?;

    for sql in post_create_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("System table setup failed: {error}"))
            })?;
    }

    for sql in navigation_index_sql(
        &definition.profile_name,
        &definition.table_name,
        table_definition_id,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Navigation index setup failed: {error}"))
            })?;
    }

    for sql in &index_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Index creation failed: {error}")))?;
    }

    Ok(CreatedManagedTable {
        table_definition_id,
        create_sql,
        index_sql,
    })
}

async fn generate_table_sql(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<(String, Vec<String>, Vec<String>), Status> {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(&definition.profile_name),
        quote_identifier(&definition.table_name)
    );
    let system_ddl = managed_system_ddl(&definition.profile_name, &definition.table_name);

    // A link renders as the column it is -- named by its ordinal like every
    // other -- so its target is resolved here and applied in the column loop.
    let mut link_targets = HashMap::new();
    for (linked_id, link_name) in &definition.links {
        let linked_table = get_table_by_id(tx, *linked_id).await?;
        link_targets.insert(link_name.clone(), linked_table);
    }

    let index_columns = definition
        .indexes
        .iter()
        .map(|display_name| {
            definition
                .columns
                .iter()
                .find(|column| &column.display_name == display_name)
                .map(|column| column.physical_name.as_str())
                .ok_or_else(|| {
                    Status::invalid_argument(format!("Index column '{display_name}' not found"))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let user_columns = definition
        .columns
        .iter()
        .map(|column| {
            let required_clause = if column.required {
                format!(
                    " {}",
                    active_required_constraint_clause(&column.physical_name, &column.field_type)?,
                )
            } else {
                String::new()
            };
            if let Some(linked_table) = link_targets.get(&column.display_name) {
                return Ok(format!(
                    "{} {} CONSTRAINT {} REFERENCES {}.{}(id){}, {} BIGINT",
                    quote_identifier(&column.physical_name),
                    LINK_SQL_TYPE,
                    quote_identifier(&foreign_key_name(&column.physical_name)),
                    quote_identifier(&linked_table.schema_name),
                    quote_identifier(&linked_table.table_name),
                    required_clause,
                    quote_identifier(&link_version_column_name(&column.physical_name)),
                ));
            }
            let ledger_clause = if column.quantity_ledger {
                " NOT NULL DEFAULT 0"
            } else if column.boolean_ledger != 0 {
                " NOT NULL DEFAULT FALSE"
            } else {
                ""
            };
            Ok(format!(
                "{} {}{}{}",
                quote_identifier(&column.physical_name),
                managed_sql_type(&column.field_type)?,
                ledger_clause,
                required_clause,
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let all_columns = system_ddl
        .leading_columns
        .into_iter()
        .chain(user_columns)
        .chain(system_ddl.trailing_columns)
        .collect::<Vec<_>>();
    let create_sql = format!(
        "CREATE TABLE {} (\n    {}\n)",
        qualified_table,
        all_columns.join(",\n    ")
    );

    let mut all_indexes = system_ddl.index_statements;
    for (_, link_name) in &definition.links {
        let column = definition
            .columns
            .iter()
            .find(|column| &column.display_name == link_name)
            .ok_or_else(|| {
                crate::error::internal(format!("Link '{link_name}' has no column of its own"))
            })?;
        all_indexes.push(format!(
            "CREATE INDEX {} ON {} ({})",
            quote_identifier(&foreign_key_index_name(
                &definition.table_name,
                &column.physical_name
            )),
            qualified_table,
            quote_identifier(&column.physical_name)
        ));
    }
    if definition.accounting_transfer {
        let columns = definition
            .columns
            .iter()
            .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
            .collect::<Vec<_>>();
        all_indexes.extend(accounting_transfer_index_sql(
            &definition.profile_name,
            &definition.table_name,
            &columns,
            &definition.indexes,
        )?);
    }
    for physical_name in index_columns {
        all_indexes.push(format!(
            "CREATE INDEX {} ON {} ({})",
            quote_identifier(&column_index_name(&definition.table_name, physical_name)),
            qualified_table,
            quote_identifier(physical_name)
        ));
    }

    Ok((create_sql, all_indexes, system_ddl.post_create_statements))
}

pub(crate) fn accounting_transfer_index_sql(
    profile_name: &str,
    table_name: &str,
    columns: &[(&str, &str)],
    indexes: &[String],
) -> Result<Vec<String>, Status> {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    [TRANSFER_SOURCE_PERIOD_COLUMN, TRANSFER_TARGET_PERIOD_COLUMN]
        .into_iter()
        .filter(|display_name| !indexes.iter().any(|index| index == display_name))
        .map(|display_name| {
            let physical_name = columns
                .iter()
                .find(|(column_name, _)| *column_name == display_name)
                .map(|(_, physical_name)| *physical_name)
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Generated accounting transfer column '{}' is missing",
                        display_name
                    ))
                })?;
            Ok(format!(
                "CREATE INDEX {} ON {} ({}) WHERE deleted = FALSE",
                quote_identifier(&column_index_name(table_name, physical_name)),
                qualified_table,
                quote_identifier(physical_name)
            ))
        })
        .collect()
}

struct LinkedTable {
    table_name: String,
    schema_name: String,
}

async fn get_table_by_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<LinkedTable, Status> {
    let row = sqlx::query_as::<_, (String, String)>(
        r#"SELECT definition.table_name, schema_meta.name
           FROM table_definitions definition
           JOIN schemas schema_meta ON schema_meta.id = definition.schema_id
           WHERE definition.id = $1"#,
    )
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Table lookup failed: {error}")))?;
    Ok(LinkedTable {
        table_name: row.0,
        schema_name: row.1,
    })
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn managed_sql_type(field_type: &str) -> Result<String, Status> {
    if field_type.eq_ignore_ascii_case("numeric") {
        Ok("NUMERIC".to_string())
    } else if field_type.eq_ignore_ascii_case("smallint") {
        Ok("SMALLINT".to_string())
    } else {
        map_field_type(field_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_system_ddl_contains_only_shared_infrastructure() {
        let ddl = managed_system_ddl("profile", "rows");
        assert!(!ddl.leading_columns.iter().any(|column| column.contains("account_id")));
        assert!(ddl.index_statements.is_empty());
        assert_eq!(ddl.post_create_statements.len(), 1);
    }

    #[test]
    fn accounting_transfer_adds_active_period_indexes() {
        assert_eq!(
            accounting_transfer_index_sql(
                "default",
                "period_transfers",
                &[
                    (TRANSFER_SOURCE_PERIOD_COLUMN, "1"),
                    (TRANSFER_TARGET_PERIOD_COLUMN, "7"),
                ],
                &[],
            )
            .unwrap(),
            vec![
                r#"CREATE INDEX "idx_period_transfers_1" ON "default"."period_transfers" ("1") WHERE deleted = FALSE"#,
                r#"CREATE INDEX "idx_period_transfers_7" ON "default"."period_transfers" ("7") WHERE deleted = FALSE"#,
            ]
        );
    }

    #[test]
    fn active_uniqueness_supports_single_and_composite_keys() {
        assert_eq!(
            active_unique_index_sql(
                "customer_number_unique",
                "tenant",
                "customers",
                &["customer_number"],
                None,
            ),
            r#"CREATE UNIQUE INDEX "customer_number_unique" ON "tenant"."customers" ("customer_number") WHERE deleted = FALSE"#
        );
        assert_eq!(
            active_unique_index_sql(
                "line_position_unique",
                "tenant",
                "lines",
                &["document_id", "position"],
                Some("document_id IS NOT NULL"),
            ),
            r#"CREATE UNIQUE INDEX "line_position_unique" ON "tenant"."lines" ("document_id", "position") WHERE deleted = FALSE AND (document_id IS NOT NULL)"#
        );
    }

    #[test]
    fn active_requiredness_ignores_deleted_rows_and_empty_text_is_missing() {
        assert_eq!(
            active_required_constraint_clause("1", "text").unwrap(),
            r#"CONSTRAINT "required_1" CHECK (deleted = TRUE OR ("1" IS NOT NULL AND "1" <> ''))"#
        );
        assert_eq!(
            active_required_constraint_clause("2", "int").unwrap(),
            r#"CONSTRAINT "required_2" CHECK (deleted = TRUE OR ("2" IS NOT NULL))"#
        );
    }
}
