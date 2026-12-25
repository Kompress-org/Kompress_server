use common::field_type::FieldType;
use crate::catalog::shared::schema_qualifier::quote_identifier;
use common::proto::kompress::table_definition::{MoneyRounding};
use common::system_column::{
    LEADING_SYSTEM_COLUMNS, ROW_FREEZE_STATE_COLUMN, ROW_RETIRED_AT_COLUMN, ROW_RETIRED_BY_COLUMN,
    ROW_VERSION_COLUMN, TRAILING_SYSTEM_COLUMNS,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::object_naming::{
    column_index_name, column_unique_index_name, foreign_key_index_name, foreign_key_name,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ManagedTableKind {
    Dynamic,
    SystemEditable,
    SystemLocked,
}

impl ManagedTableKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Dynamic => "dynamic",
            Self::SystemEditable => "system_editable",
            Self::SystemLocked => "system_locked",
        }
    }

    pub(crate) fn is_system(self) -> bool {
        self != Self::Dynamic
    }
}

impl TryFrom<String> for ManagedTableKind {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "dynamic" => Ok(Self::Dynamic),
            "system_editable" => Ok(Self::SystemEditable),
            "system_locked" => Ok(Self::SystemLocked),
            _ => Err(anyhow::anyhow!("Unknown managed table kind '{value}'")),
        }
    }
}

impl sqlx::Type<Postgres> for ManagedTableKind {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        <String as sqlx::Type<Postgres>>::type_info()
    }

    fn compatible(ty: &sqlx::postgres::PgTypeInfo) -> bool {
        <String as sqlx::Type<Postgres>>::compatible(ty)
    }
}

impl From<ManagedTableKind> for common::proto::kompress::table_definition::ManagedTableKind {
    fn from(kind: ManagedTableKind) -> Self {
        match kind {
            ManagedTableKind::Dynamic => Self::Dynamic,
            ManagedTableKind::SystemEditable => Self::SystemEditable,
            ManagedTableKind::SystemLocked => Self::SystemLocked,
        }
    }
}

impl<'r> sqlx::Decode<'r, Postgres> for ManagedTableKind {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        let value = <String as sqlx::Decode<'r, Postgres>>::decode(value)?;
        Self::try_from(value).map_err(Into::into)
    }
}

#[derive(Debug)]
pub(crate) struct ManagedColumnDefinition {
    pub(crate) virtual_value: bool,
    pub(crate) ordinal: i32,
    pub(crate) display_name: String,
    pub(crate) physical_name: String,
    pub(crate) field_type: FieldType,
    pub(crate) rounding: MoneyRounding,
    pub(crate) currency: Option<String>,
    pub(crate) row_currency: common::row_currency::RowCurrency,
    pub(crate) required: bool,
    pub(crate) quantity_ledger: bool,
    pub(crate) boolean_ledger: i32,
    /// Resolved physical identity of the generated column's parent.
    pub(crate) generated_from_physical_column: Option<String>,
    pub(crate) generated_role: Option<String>,
    pub(crate) hidden_from_forms: bool,
    pub(crate) invoice_template_managed: bool,
    pub(crate) option_aliases: Vec<common::blueprint::OptionAliasContract>,
}

#[derive(Debug)]
pub(crate) struct ManagedTableDefinition {
    pub(crate) default_currency: Option<String>,
    pub(crate) schema_id: i64,
    pub(crate) global: bool,
    pub(crate) profile_name: String,
    pub(crate) table_name: String,
    pub(crate) stored_columns: Vec<crate::table_definition::models::ColumnDeclaration>,
    pub(crate) columns: Vec<ManagedColumnDefinition>,
    pub(crate) indexes: Vec<String>,
    /// Linked table id and the column naming the link. The name matches the
    /// LINK column in `columns` that carries it.
    pub(crate) links: Vec<(i64, String)>,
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

pub(crate) fn managed_system_ddl(profile_name: &str, table_name: &str) -> ManagedSystemDdl {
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
    leading_columns.push(format!(
        "{} TEXT NOT NULL DEFAULT 'open' CHECK ({} IN ('open', 'frozen', 'sealed'))",
        quote_identifier(ROW_FREEZE_STATE_COLUMN),
        quote_identifier(ROW_FREEZE_STATE_COLUMN),
    ));

    leading_columns.push(format!("{} TIMESTAMPTZ", quote_identifier(ROW_RETIRED_AT_COLUMN)));
    leading_columns.push(format!("{} UUID", quote_identifier(ROW_RETIRED_BY_COLUMN)));

    ManagedSystemDdl {
        leading_columns,
        trailing_columns: TRAILING_SYSTEM_COLUMNS
            .iter()
            .map(|column| column.definition.to_string())
            .collect(),
        post_create_statements: vec![
            format!(
                "CREATE TRIGGER bump_row_revision BEFORE UPDATE ON {} FOR EACH ROW EXECUTE FUNCTION public.bump_row_revision()",
                qualified_table
            ),
            format!(
                "CREATE TRIGGER enforce_row_immutability BEFORE UPDATE OR DELETE ON {} FOR EACH ROW EXECUTE FUNCTION public.enforce_row_immutability()",
                qualified_table
            ),
        ],
        index_statements: Vec::new(),
    }
}

fn table_tracking_sql(
    profile_name: &str,
    table_name: &str,
    table_definition_id: i64,
) -> [String; 3] {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(table_name)
    );
    [
        format!(
            "CREATE INDEX {} ON {} (id) WHERE deleted = FALSE AND retired_at IS NULL",
            quote_identifier(&format!("idx_nav_visible_{table_definition_id}")),
            qualified_table
        ),
        format!(
            "CREATE TRIGGER track_table_navigation_visibility \
             AFTER INSERT OR DELETE OR UPDATE OF deleted, retired_at ON {} \
             FOR EACH ROW EXECUTE FUNCTION public.track_table_navigation_visibility('{}')",
            qualified_table, table_definition_id
        ),
        format!(
            "CREATE TRIGGER track_managed_record_change \
             AFTER INSERT OR UPDATE OR DELETE ON {} \
             FOR EACH ROW EXECUTE FUNCTION public.track_managed_record_change('{}')",
            qualified_table, table_definition_id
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

pub(crate) async fn create_managed_table(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<CreatedManagedTable, Status> {
    let modules = crate::capabilities::for_profile_on(&mut **tx, &definition.profile_name).await?;
    modules.validate_field_types(
        definition
            .columns
            .iter()
            // The declaration already checked copied values. LOOKUP resolves
            // the field type in the profile that owns the source column.
            .filter(|column| !column.virtual_value)
            .map(|column| &column.field_type),
    )?;
    let table_definition_id = crate::catalog::shared::entries::create_catalog_entry(
        tx,
        definition,
        crate::catalog::shared::entries::ValidationPolicy::Defaults,
    )
    .await?;
    let mut create_sql = create_table_storage(
        tx,
        &definition.profile_name,
        &definition.table_name,
        &definition.columns,
        table_definition_id,
    )
    .await?;
    for (target_id, alias) in &definition.links {
        let column = definition
            .columns
            .iter()
            .find(|column| &column.display_name == alias)
            .ok_or_else(|| crate::error::internal("Link column is missing"))?;
        if column.virtual_value {
            continue;
        }
        create_sql.push_str(";\n");
        create_sql.push_str(
            &attach_table_relationship(
                tx,
                &definition.profile_name,
                &definition.table_name,
                &column.physical_name,
                *target_id,
            )
            .await?,
        );
    }
    let index_sql = finalize_table_indexes(tx, definition).await?;
    Ok(CreatedManagedTable {
        table_definition_id,
        create_sql,
        index_sql,
    })
}

pub(crate) async fn create_table_storage(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: &str,
    columns: &[ManagedColumnDefinition],
    table_id: i64,
) -> Result<String, Status> {
    let system = managed_system_ddl(profile, table);
    let mut definitions = system.leading_columns;
    for column in columns.iter().filter(|column| !column.virtual_value) {
        let ledger = crate::table_definition::models::ledger_default_clause(
            &column.field_type,
            column.quantity_ledger,
            column.boolean_ledger,
        );
        definitions.push(format!(
            "{} {}{}",
            quote_identifier(&column.physical_name),
            crate::table_definition::models::field_type_sql(&column.field_type)
                .ok_or_else(|| crate::error::internal("Compound column has no storage type"))?,
            ledger
        ));
    }
    definitions.extend(system.trailing_columns);
    let sql = format!(
        "CREATE TABLE {}.{} ({})",
        quote_identifier(profile),
        quote_identifier(table),
        definitions.join(", ")
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE SCHEMA IF NOT EXISTS {}",
        quote_identifier(profile)
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    for statement in system
        .post_create_statements
        .into_iter()
        .chain(table_tracking_sql(profile, table, table_id))
    {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    }
    Ok(sql)
}

pub(crate) async fn attach_table_relationship(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table: &str,
    physical: &str,
    target_id: i64,
) -> Result<String, Status> {
    let target = get_table_by_id(tx, target_id).await?;
    let sql = format!(
        "ALTER TABLE {}.{} ADD COLUMN {} BIGINT, ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {}.{}(id)",
        quote_identifier(profile),
        quote_identifier(table),
        quote_identifier(&link_version_column_name(physical)),
        quote_identifier(&foreign_key_name(physical)),
        quote_identifier(physical),
        quote_identifier(&target.schema_name),
        quote_identifier(&target.table_name),
    );
    sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(sql)
}

pub(crate) async fn finalize_table_indexes(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<Vec<String>, Status> {
    let indexes = generate_index_sql(tx, definition).await?;
    for sql in &indexes {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    }
    Ok(indexes)
}

async fn generate_index_sql(
    tx: &mut Transaction<'_, Postgres>,
    definition: &ManagedTableDefinition,
) -> Result<Vec<String>, Status> {
    let qualified_table = format!(
        "{}.{}",
        quote_identifier(&definition.profile_name),
        quote_identifier(&definition.table_name)
    );
    let system_ddl = managed_system_ddl(&definition.profile_name, &definition.table_name);

    let index_columns = definition
        .indexes
        .iter()
        .map(|display_name| {
            definition
                .columns
                .iter()
                .find(|column| &column.display_name == display_name)
                .map(|column| {
                    if column.virtual_value {
                        Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e1e3319036f6"))
                    } else {
                        Ok(column.physical_name.as_str())
                    }
                })
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-25d8b0f138ea",
                        &[("v0", format!("{}", display_name))],
                    )
                })?
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut all_indexes = system_ddl.index_statements;
    for (_, link_name) in &definition.links {
        let column = definition
            .columns
            .iter()
            .find(|column| &column.display_name == link_name)
            .ok_or_else(|| {
                crate::error::internal(format!("Link '{link_name}' has no column of its own"))
            })?;
        if column.virtual_value {
            continue;
        }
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
    let capability_columns = definition
        .columns
        .iter()
        .map(|column| crate::capabilities::IndexColumn {
            display_name: &column.display_name,
            physical_name: &column.physical_name,
            field_type: &column.field_type,
        })
        .collect::<Vec<_>>();
    all_indexes.extend(
        crate::capabilities::for_profile_on(&mut **tx, &definition.profile_name)
            .await?
            .indexes(&crate::capabilities::IndexContext {
                profile_name: &definition.profile_name,
                table_name: &definition.table_name,
                columns: &capability_columns,
                explicit_indexes: &definition.indexes,
            })?,
    );
    for physical_name in index_columns {
        all_indexes.push(format!(
            "CREATE INDEX {} ON {} ({})",
            quote_identifier(&column_index_name(&definition.table_name, physical_name)),
            qualified_table,
            quote_identifier(physical_name)
        ));
    }
    for stored in definition.stored_columns.iter().filter(|column| column.unique) {
        let column = definition
            .columns
            .iter()
            .find(|column| column.display_name == stored.name)
            .ok_or_else(|| {
                crate::error::internal(format!("Unique column '{}' has no column", stored.name))
            })?;
        if column.virtual_value {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-0f801dd624f2"));
        }
        all_indexes.push(active_unique_index_sql(
            &column_unique_index_name(&definition.table_name, &column.physical_name),
            &definition.profile_name,
            &definition.table_name,
            &[column.physical_name.as_str()],
            None,
        ));
    }

    Ok(all_indexes)
}

struct LinkedTable {
    table_name: String,
    schema_name: String,
}

async fn get_table_by_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<LinkedTable, Status> {
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_id).await?;
    let (schema_name, table_name) = match source.storage {
        Some(storage) => (storage.schema, storage.relation),
        None => (source.schema, source.relation),
    };
    Ok(LinkedTable {
        table_name,
        schema_name,
    })
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_system_ddl_contains_only_shared_infrastructure() {
        let ddl = managed_system_ddl("profile", "rows");
        assert!(
            !ddl.leading_columns
                .iter()
                .any(|column| column.contains("account_id"))
        );
        assert!(ddl.leading_columns.iter().any(|column| column == r#""retired_at" TIMESTAMPTZ"#));
        assert!(ddl.leading_columns.iter().any(|column| column == r#""retired_by" UUID"#));
        assert!(ddl.index_statements.is_empty());
        assert_eq!(ddl.post_create_statements.len(), 2);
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
}
