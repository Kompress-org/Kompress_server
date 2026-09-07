use crate::accounting::table_definition::accounting_transfer_index_sql;
use common::money::MoneyRounding;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::db::DatabaseContext;
use crate::accounting::{
    clone_accounting_definitions, clone_accounting_transfer_definitions,
    provision_accounts_system_table, provision_journal_system_table, register_account_catalog,
    require_account_catalog,
};
use crate::document_data::provision_enabled_invoice_templates_system_table;
use crate::quantity_ledger::provision_quantity_ledger_system_table;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
use crate::catalog::object_naming::{column_index_name, foreign_key_index_name, foreign_key_name};
use crate::table_definition::managed_table::{
    link_version_column_name, managed_system_ddl,
};
use crate::accounting::schema::{ACCOUNT_FIELD_TYPE};
use crate::table_definition::models::{map_field_type};
use crate::table_script::DependencyAnalyzer;
use common::proto::komp_ac::table_definition::{
    ColumnDefinition, CopyProfileRequest, CopyProfileResponse,
};
use serde_json::Value;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

mod portable;

pub use portable::{export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import};

#[derive(Clone)]
struct SourceTable {
    id: i64,
    table_name: String,
    global: bool,
    /// Family root in the source profile, if this table is a generated child.
    root_table_definition_id: Option<i64>,
    columns: Value,
    indexes: Value,
    deleted: bool,
    row_display_columns: Vec<String>,
    accounting: bool,
    accounting_transfer: bool,
}

struct ColumnMapping {
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: String,
    sql_type: String,
    rounding: MoneyRounding,
    currency: Option<String>,
    /// Copied as it stands: the copy keeps the physical names of the table it
    /// came from, so a companion's parent is the same column in both.
    generated_from_physical_column: Option<String>,
    generated_role: Option<String>,
    hidden_from_forms: bool,
    invoice_template_managed: bool,
    quantity_ledger: bool,
    boolean_ledger: i32,
}

struct Link {
    source_table_id: i64,
    source_table_name: String,
    linked_table_id: i64,
    /// The link column's physical name, which the copy preserves.
    physical_name: String,
    linked_table_name: String,
    linked_table_global: bool,
}

struct CopyStats {
    tables_copied: i32,
    scripts_copied: i32,
    warnings: Vec<String>,
}

/// Copies source tables into a target profile without copying table row data.
///
/// When `table_names` is empty, the whole profile structure is copied. When
/// `table_names` is provided, only those tables are copied. Links may point to
/// selected copied tables or to tables that already exist in the target profile.
pub async fn copy_profile(
    db_pool: &DatabaseContext,
    request: CopyProfileRequest,
) -> Result<CopyProfileResponse, Status> {
    let source_profile_name =
        validate_exact_identifier(&request.source_profile_name, "Source profile name")?;
    let target_profile_name =
        super::post_table_definition::validate_user_profile(&request.target_profile_name)?;
    let selected_table_names = validate_selected_table_names(request.table_names)?;

    if is_reserved_schema(&target_profile_name) {
        return Err(Status::invalid_argument(
            "Target profile name is reserved and cannot be used",
        ));
    }

    if source_profile_name == target_profile_name {
        return Err(Status::invalid_argument(
            "Source and target profile names must be different",
        ));
    }

    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_copy_profile(
        &mut tx,
        &source_profile_name,
        &target_profile_name,
        &selected_table_names,
    )
    .await
    {
        Ok(stats) => {
            schema_change.commit(tx)
                .await
                .map_err(|e| crate::error::internal(format!("Failed to commit transaction: {}", e)))?;
            Ok(CopyProfileResponse {
                success: true,
                message: success_message(
                    &source_profile_name,
                    &target_profile_name,
                    &stats.warnings,
                ),
                tables_copied: stats.tables_copied,
                scripts_copied: stats.scripts_copied,
            })
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

async fn execute_copy_profile(
    tx: &mut Transaction<'_, Postgres>,
    source_profile_name: &str,
    target_profile_name: &str,
    selected_table_names: &[String],
) -> Result<CopyStats, Status> {
    let source_schema_id = get_schema_id(tx, source_profile_name)
        .await?
        .ok_or_else(|| Status::not_found("Source profile not found"))?;

    let (target_schema_id, target_profile_is_new) =
        get_or_create_target_schema(tx, source_schema_id, target_profile_name).await?;
    if target_profile_is_new {
        provision_enabled_invoice_templates_system_table(tx, target_schema_id, target_profile_name)
            .await?;
    }

    let source_tables = select_source_tables(
        load_source_tables(tx, source_schema_id).await?,
        selected_table_names,
    )?;
    let mut copies_account_catalog = false;
    let mut copies_quantity_ledger = false;
    for table in &source_tables {
        let columns = serde_json::from_value::<Vec<ColumnDefinition>>(table.columns.clone())
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to inspect copied table '{}': {error}",
                    table.table_name
                ))
            })?;
        copies_account_catalog |= columns
            .iter()
            .any(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE));
        copies_quantity_ledger |= columns.iter().any(|column| column.quantity_ledger);
    }
    if copies_account_catalog {
        let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency FROM schemas WHERE id = $1",
        )
        .bind(target_schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read target accounting currency: {error}"))
        })?;
        provision_journal_system_table(
            tx,
            target_schema_id,
            target_profile_name,
            accounting_currency.as_deref(),
        )
        .await?;
        provision_accounts_system_table(tx, target_schema_id, target_profile_name).await?;
    }
    if target_profile_is_new || copies_quantity_ledger {
        provision_quantity_ledger_system_table(tx, target_schema_id, target_profile_name).await?;
    }
    let copied_accounting_definitions = source_tables
        .iter()
        .filter(|table| table.accounting)
        .count();
    if copied_accounting_definitions > 1 {
        return Err(Status::failed_precondition(
            "The selected tables contain more than one ACCOUNTING definition",
        ));
    }
    if copied_accounting_definitions == 1 {
        let target_has_accounting = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (
                   SELECT 1
                   FROM table_accounting_definitions accounting
                   JOIN table_definitions definition
                     ON definition.id = accounting.table_definition_id
                   WHERE definition.schema_id = $1
               )"#,
        )
        .bind(target_schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Target ACCOUNTING definition lookup failed: {error}"))
        })?;
        if target_has_accounting {
            return Err(Status::already_exists(
                "The target profile already contains an ACCOUNTING definition",
            ));
        }
    }
    let mut table_id_map = HashMap::with_capacity(source_tables.len());
    let target_existing_tables = load_target_table_ids(tx, target_schema_id).await?;
    ensure_selected_tables_do_not_exist(&source_tables, &target_existing_tables)?;

    for table in &source_tables {
        let new_id = sqlx::query(
            r#"
            INSERT INTO table_definitions (deleted, table_name, columns, indexes, schema_id, row_display_columns)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id
            "#,
        )
        .bind(table.deleted)
        .bind(&table.table_name)
        .bind(table.columns.clone())
        .bind(table.indexes.clone())
        .bind(target_schema_id)
        .bind(&table.row_display_columns)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to copy table metadata: {}", e)))?
        .get::<i64, _>("id");

        table_id_map.insert(table.id, new_id);
    }

    // Copied tables keep their family structure, so a grant on the copied root
    // covers the copied children exactly as it did in the source profile.
    for table in &source_tables {
        let Some(source_root_id) = table.root_table_definition_id else {
            continue;
        };
        // A family whose root was not part of the selection cannot be
        // reconstructed; the child then stands alone as its own root.
        let Some(target_root_id) = table_id_map.get(&source_root_id).copied() else {
            continue;
        };
        let target_table_id = mapped_table_id(&table_id_map, table.id)?;
        sqlx::query("UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1")
            .bind(target_table_id)
            .bind(target_root_id)
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to copy table family: {}", e)))?;
    }

    let mut warnings = Vec::new();
    let links = select_links(
        load_links(tx, source_schema_id).await?,
        &source_tables,
        &target_existing_tables,
        &mut warnings,
    )?;

    for table in &source_tables {
        let target_table_id = mapped_table_id(&table_id_map, table.id)?;
        let columns = load_column_mappings(tx, table.id).await?;
        copy_column_mappings(tx, target_table_id, &columns).await?;
        copy_column_option_aliases(tx, table.id, target_table_id).await?;
        create_physical_table(
            tx,
            target_profile_name,
            &table.table_name,
            &columns,
            target_table_id,
        )
        .await?;

        if table.table_name == crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME {
            crate::exchange_rates::constrain_custom_rate_table(
                tx,
                target_profile_name,
                target_table_id,
            )
            .await?;
        }

        if let Some(account_column) = columns
            .iter()
            .find(|column| column.field_type == ACCOUNT_FIELD_TYPE)
        {
            register_account_catalog(
                tx,
                target_schema_id,
                target_profile_name,
                target_table_id,
                &table.table_name,
                &account_column.display_name,
            )
            .await?;
        }
    }

    for link in &links {
        let source_id = mapped_table_id(&table_id_map, link.source_table_id)?;
        let linked_id = linked_target_table_id(link, &table_id_map, &target_existing_tables)?;
        // The copy keeps physical names, so the link's column is found by the
        // name it had in the source profile.
        let column_id = sqlx::query_scalar::<_, i64>(
            r#"SELECT id FROM table_definition_columns
               WHERE table_definition_id = $1 AND physical_name = $2"#,
        )
        .bind(source_id)
        .bind(&link.physical_name)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to find copied link column: {}", e)))?
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Copied table '{}' has no column for its link",
                link.source_table_name
            ))
        })?;

        sqlx::query(
            r#"
            INSERT INTO table_definition_links
                (column_id, source_table_id, linked_table_id, version_column_name)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(column_id)
        .bind(source_id)
        .bind(linked_id)
        .bind(link_version_column_name(&link.physical_name))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to copy table link: {}", e)))?;

        add_link_version_column(tx, target_profile_name, link).await?;
        add_foreign_key(tx, target_profile_name, link).await?;
    }

    copy_link_projections(tx, &table_id_map).await?;

    for table in &source_tables {
        let columns = load_column_mappings(tx, table.id).await?;
        let indexes = parse_indexes(&table.indexes, &table.table_name)?;
        create_indexes(
            tx,
            target_profile_name,
            &table.table_name,
            &columns,
            &indexes,
            table.accounting_transfer,
            links.iter().filter(|link| link.source_table_id == table.id),
        )
        .await?;
    }

    copy_validation_rules(tx, &table_id_map).await?;
    if source_tables.iter().any(|table| table.accounting) {
        require_account_catalog(tx, target_schema_id).await?;
    }
    clone_accounting_definitions(tx, &table_id_map).await?;
    clone_accounting_transfer_definitions(tx, &table_id_map).await?;
    copy_enabled_invoice_templates(
        tx,
        source_profile_name,
        target_profile_name,
        &table_id_map,
    )
    .await?;
    let scripts_copied =
        copy_scripts(tx, source_schema_id, target_schema_id, &table_id_map).await?;

    Ok(CopyStats {
        tables_copied: source_tables.len() as i32,
        scripts_copied,
        warnings,
    })
}

async fn copy_enabled_invoice_templates(
    tx: &mut Transaction<'_, Postgres>,
    source_profile_name: &str,
    target_profile_name: &str,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    let source_table = format!(
        "{}.{}",
        quote_identifier(source_profile_name),
        quote_identifier(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME),
    );
    let target_table = format!(
        "{}.{}",
        quote_identifier(target_profile_name),
        quote_identifier(crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME),
    );
    let select_sql = format!(
        "SELECT template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id \
         FROM {source_table}"
    );
    let enabled = sqlx::query_as::<_, (i64, i64, String, String, i64)>(sqlx::AssertSqlSafe(select_sql))
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to load enabled invoice templates: {error}"))
        })?;
    let insert_sql = format!(
        "INSERT INTO {target_table} \
         (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id) \
         VALUES ($1, $2, $3, $4, $5)"
    );
    for (template_id, version_id, template_name, input_table_name, source_root_id) in enabled {
        let Some(target_root_id) = table_id_map.get(&source_root_id) else {
            continue;
        };
        sqlx::query(sqlx::AssertSqlSafe(insert_sql.clone()))
            .bind(template_id)
            .bind(version_id)
            .bind(template_name)
            .bind(input_table_name)
            .bind(target_root_id)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to copy enabled invoice template: {error}"))
            })?;
    }
    Ok(())
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

fn success_message(
    source_profile_name: &str,
    target_profile_name: &str,
    warnings: &[String],
) -> String {
    let mut message = format!(
        "Copied profile '{}' to '{}' without table data",
        source_profile_name, target_profile_name
    );

    if !warnings.is_empty() {
        message.push_str(". Warnings: ");
        message.push_str(&warnings.join("; "));
    }

    message
}

/// Validates the optional table subset requested by the caller.
fn validate_selected_table_names(table_names: Vec<String>) -> Result<Vec<String>, Status> {
    let mut seen = HashSet::new();
    let mut validated = Vec::with_capacity(table_names.len());

    for table_name in table_names {
        let table_name = validate_table_identifier(&table_name, TableIdentifierKind::UserTable)?;
        if !seen.insert(common::alias::canonical_table_name(&table_name)) {
            return Err(Status::invalid_argument(format!(
                "Duplicate table name '{}'",
                table_name
            )));
        }
        validated.push(table_name);
    }

    Ok(validated)
}

/// Returns either all source tables or the explicit subset requested by name.
fn select_source_tables(
    source_tables: Vec<SourceTable>,
    selected_table_names: &[String],
) -> Result<Vec<SourceTable>, Status> {
    if selected_table_names.is_empty() {
        return Ok(source_tables);
    }

    let selected = selected_table_names
        .iter()
        .map(|name| common::alias::canonical_table_name(name))
        .collect::<HashSet<_>>();
    let available = source_tables
        .iter()
        .map(|table| common::alias::canonical_table_name(&table.table_name))
        .collect::<HashSet<_>>();

    for table_name in selected_table_names {
        if !available.contains(&common::alias::canonical_table_name(table_name)) {
            return Err(Status::not_found(format!(
                "Selected table '{}' not found in source profile",
                table_name
            )));
        }
    }

    Ok(source_tables
        .into_iter()
        .filter(|table| selected.contains(&common::alias::canonical_table_name(&table.table_name)))
        .collect())
}

/// Keeps links for copied tables and allows unselected targets only if they already exist.
fn select_links(
    links: Vec<Link>,
    source_tables: &[SourceTable],
    target_existing_tables: &HashMap<String, i64>,
    warnings: &mut Vec<String>,
) -> Result<Vec<Link>, Status> {
    let selected_table_ids = source_tables
        .iter()
        .map(|table| table.id)
        .collect::<HashSet<_>>();

    links
        .into_iter()
        .filter(|link| selected_table_ids.contains(&link.source_table_id))
        .map(|link| {
            if link.linked_table_global {
                return Ok(link);
            }
            if !selected_table_ids.contains(&link.linked_table_id) {
                if target_existing_tables.contains_key(&common::alias::canonical_table_name(&link.linked_table_name)) {
                    warnings.push(format!(
                        "Table '{}' links to existing target table '{}'",
                        link.source_table_name, link.linked_table_name
                    ));
                } else {
                    return Err(Status::failed_precondition(format!(
                        "Selected table '{}' depends on unselected linked table '{}'",
                        link.source_table_name, link.linked_table_name
                    )));
                }
            }
            Ok(link)
        })
        .collect()
}

async fn get_or_create_target_schema(
    tx: &mut Transaction<'_, Postgres>,
    source_schema_id: i64,
    target_profile_name: &str,
) -> Result<(i64, bool), Status> {
    if let Some(target_schema_id) = get_schema_id(tx, target_profile_name).await? {
        ensure_physical_schema(tx, target_profile_name).await?;
        return Ok((target_schema_id, false));
    }

    let target_schema_id = sqlx::query(
        r#"
        INSERT INTO schemas (name, description, is_active, accounting_currency)
        SELECT $1, description, is_active, accounting_currency
        FROM schemas
        WHERE id = $2
        RETURNING id
        "#,
    )
    .bind(target_profile_name)
    .bind(source_schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to create target profile: {}", e)))?
    .get::<i64, _>("id");

    sqlx::query(
        r#"INSERT INTO profile_enabled_rate_sources (schema_id, source_id, enabled_at)
           SELECT $1, source_id, enabled_at
           FROM profile_enabled_rate_sources
           WHERE schema_id = $2"#,
    )
    .bind(target_schema_id)
    .bind(source_schema_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to copy enabled profile rate sources: {error}"
    )))?;

    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_sources
           (schema_id, foreign_currency, source_id, enabled_at)
           SELECT $1, foreign_currency, source_id, enabled_at
           FROM profile_foreign_currency_sources WHERE schema_id = $2"#,
    )
    .bind(target_schema_id)
    .bind(source_schema_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to copy profile currency sources: {error}"
    )))?;

    sqlx::query(
        r#"INSERT INTO profile_foreign_currency_source_defaults
           (schema_id, foreign_currency, source_id, selected_at)
           SELECT $1, foreign_currency, source_id, selected_at
           FROM profile_foreign_currency_source_defaults
           WHERE schema_id = $2 ORDER BY id"#,
    )
    .bind(target_schema_id)
    .bind(source_schema_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!(
        "Failed to copy profile default rate sources: {error}"
    )))?;

    ensure_physical_schema(tx, target_profile_name).await?;
    Ok((target_schema_id, true))
}

async fn ensure_physical_schema(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<(), Status> {
    let create_schema_sql = format!(r#"CREATE SCHEMA IF NOT EXISTS "{}""#, profile_name);
    sqlx::query(sqlx::AssertSqlSafe(create_schema_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to create target schema: {}", e)))?;
    Ok(())
}

async fn get_schema_id(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
) -> Result<Option<i64>, Status> {
    sqlx::query("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_optional(&mut **tx)
        .await
        .map(|row| row.map(|row| row.get::<i64, _>("id")))
        .map_err(|e| crate::error::internal(format!("Profile lookup failed: {}", e)))
}

async fn load_target_table_ids(
    tx: &mut Transaction<'_, Postgres>,
    target_schema_id: i64,
) -> Result<HashMap<String, i64>, Status> {
    let rows = sqlx::query(
        r#"
        SELECT id, table_name
        FROM table_definitions
        WHERE schema_id = $1
        "#,
    )
    .bind(target_schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load target tables: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| {
            let table_name: String = row.get("table_name");
            (common::alias::canonical_table_name(&table_name), row.get("id"))
        })
        .collect())
}

fn ensure_selected_tables_do_not_exist(
    source_tables: &[SourceTable],
    target_existing_tables: &HashMap<String, i64>,
) -> Result<(), Status> {
    for table in source_tables {
        if target_existing_tables.contains_key(&common::alias::canonical_table_name(&table.table_name)) {
            return Err(Status::already_exists(format!(
                "Target profile already has table '{}'",
                table.table_name
            )));
        }
    }

    Ok(())
}

fn linked_target_table_id(
    link: &Link,
    copied_table_id_map: &HashMap<i64, i64>,
    target_existing_tables: &HashMap<String, i64>,
) -> Result<i64, Status> {
    if link.linked_table_global {
        return Ok(link.linked_table_id);
    }

    if let Some(id) = copied_table_id_map.get(&link.linked_table_id) {
        return Ok(*id);
    }

    target_existing_tables
        .get(&common::alias::canonical_table_name(&link.linked_table_name))
        .copied()
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Linked table '{}' was not copied and does not exist in target profile",
                link.linked_table_name
            ))
        })
}

async fn load_source_tables(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<SourceTable>, Status> {
    let rows = sqlx::query(
        r#"
        SELECT definition.id, definition.table_name, definition.is_global, definition.columns,
               definition.indexes, definition.deleted, definition.row_display_columns,
               definition.root_table_definition_id,
               EXISTS (
                   SELECT 1
                   FROM table_accounting_definitions accounting
                   WHERE accounting.table_definition_id = definition.id
               ) AS accounting,
               EXISTS (
                   SELECT 1
                   FROM table_accounting_transfer_definitions transfer
                   WHERE transfer.table_definition_id = definition.id
               ) AS accounting_transfer
        FROM table_definitions definition
        WHERE definition.schema_id = $1 AND definition.table_kind = 'dynamic'
        ORDER BY definition.id
        "#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load source tables: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| SourceTable {
            id: row.get("id"),
            table_name: row.get("table_name"),
            global: row.get("is_global"),
            root_table_definition_id: row.get("root_table_definition_id"),
            columns: row.get("columns"),
            indexes: row.get("indexes"),
            deleted: row.get("deleted"),
            row_display_columns: row.get("row_display_columns"),
            accounting: row.get("accounting"),
            accounting_transfer: row.get("accounting_transfer"),
        })
        .collect())
}

async fn load_column_mappings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<ColumnMapping>, Status> {
    let stored_columns: Vec<ColumnDefinition> = sqlx::query_scalar(
        "SELECT columns FROM table_definitions WHERE id = $1",
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load stored columns: {}", e)))
    .and_then(|value: Value| serde_json::from_value(value).map_err(|e| crate::error::internal(format!("Failed to parse stored columns: {}", e))))?;
    let rows = sqlx::query(
        r#"
        SELECT ordinal, physical_name, display_name, field_type, rounding, currency,
               generated_from_physical_column, generated_role, hidden_from_forms,
               invoice_template_managed
        FROM table_definition_columns
        WHERE table_definition_id = $1
        ORDER BY ordinal
        "#,
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load column mappings: {}", e)))?;

    rows.into_iter()
        .enumerate()
        .map(|(index, row)| {
            let field_type: String = row.get("field_type");
            let stored = stored_columns.get(index).ok_or_else(|| crate::error::internal("Stored column metadata is incomplete"))?;
            Ok(ColumnMapping {
                ordinal: row.get("ordinal"),
                physical_name: row.get("physical_name"),
                display_name: row.get("display_name"),
                sql_type: map_field_type(&field_type)?,
                field_type,
                rounding: crate::column_types::money::read_rounding(&row, "rounding")
                    .map_err(|error| crate::error::internal(format!("Invalid column rounding: {error}")))?,
                currency: row.get("currency"),
                generated_from_physical_column: row.get("generated_from_physical_column"),
                generated_role: row.get("generated_role"),
                hidden_from_forms: row.get("hidden_from_forms"),
                invoice_template_managed: row.get("invoice_template_managed"),
                quantity_ledger: stored.quantity_ledger,
                boolean_ledger: stored.boolean_ledger,
            })
        })
        .collect()
}

async fn copy_column_mappings(
    tx: &mut Transaction<'_, Postgres>,
    target_table_id: i64,
    columns: &[ColumnMapping],
) -> Result<(), Status> {
    for column in columns {
        sqlx::query(
            r#"
            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type,
                rounding, currency, generated_from_physical_column, generated_role,
                hidden_from_forms, invoice_template_managed
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(target_table_id)
        .bind(column.ordinal)
        .bind(&column.physical_name)
        .bind(&column.display_name)
        .bind(common::alias::canonical_alias(&column.display_name))
        .bind(&column.field_type)
        .bind(column.rounding.as_storage_str())
        .bind(&column.currency)
        .bind(&column.generated_from_physical_column)
        .bind(&column.generated_role)
        .bind(column.hidden_from_forms)
        .bind(column.invoice_template_managed)
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to copy column mapping: {}", e)))?;
    }

    Ok(())
}

async fn copy_column_option_aliases(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    target_table_id: i64,
) -> Result<(), Status> {
    sqlx::query(
        r#"INSERT INTO column_option_value_aliases
               (column_id, canonical_value, display_alias, canonical_display_alias)
           SELECT target_column.id, alias.canonical_value, alias.display_alias,
                  alias.canonical_display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns source_column ON source_column.id = alias.column_id
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = $2
            AND target_column.physical_name = source_column.physical_name
           WHERE source_column.table_definition_id = $1"#,
    )
    .bind(source_table_id)
    .bind(target_table_id)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to copy option aliases: {error}")))?;
    Ok(())
}

async fn load_links(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<Link>, Status> {
    let rows = sqlx::query(
        r#"
        SELECT
            tdl.source_table_id,
            source.table_name AS source_table_name,
            tdl.linked_table_id,
            tdc.physical_name,
            linked.table_name AS linked_table_name,
            linked.is_global AS linked_table_global
        FROM table_definition_links tdl
        JOIN table_definitions source ON source.id = tdl.source_table_id
        JOIN table_definitions linked ON linked.id = tdl.linked_table_id
        JOIN schemas linked_schema ON linked_schema.id = linked.schema_id
        JOIN table_definition_columns tdc ON tdc.id = tdl.column_id
        WHERE source.schema_id = $1
        ORDER BY tdl.source_table_id, tdc.ordinal
        "#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load table links: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| Link {
            source_table_id: row.get("source_table_id"),
            source_table_name: row.get("source_table_name"),
            linked_table_id: row.get("linked_table_id"),
            physical_name: row.get("physical_name"),
            linked_table_name: row.get("linked_table_name"),
            linked_table_global: row.get("linked_table_global"),
        })
        .collect())
}

async fn create_physical_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    columns: &[ColumnMapping],
    table_definition_id: i64,
) -> Result<(), Status> {
    let system_ddl = managed_system_ddl(profile_name, table_name);
    let mut sql_columns = system_ddl.leading_columns;

    sql_columns.extend(
        columns
            .iter()
            .map(|column| {
                let ledger_clause = if column.quantity_ledger {
                    " NOT NULL DEFAULT 0"
                } else if column.boolean_ledger != 0 {
                    " NOT NULL DEFAULT FALSE"
                } else {
                    ""
                };
                format!(r#""{}" {}{}"#, column.physical_name, column.sql_type, ledger_clause)
            }),
    );
    sql_columns.extend(system_ddl.trailing_columns);

    let create_sql = format!(
        r#"CREATE TABLE "{}"."{}" ({})"#,
        profile_name,
        table_name,
        sql_columns.join(", ")
    );

    sqlx::query(sqlx::AssertSqlSafe(create_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to create copied table: {}", e)))?;

    for statement in system_ddl.post_create_statements {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to set up copied table: {}", e)))?;
    }

    for statement in crate::table_definition::managed_table::navigation_index_sql(
        profile_name,
        table_name,
        table_definition_id,
    ) {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut **tx)
            .await
            .map_err(|e| {
                crate::error::internal(format!("Failed to set up copied navigation index: {}", e))
            })?;
    }

    for statement in system_ddl.index_statements {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(&mut **tx)
            .await
            .map_err(|e| {
                crate::error::internal(format!("Failed to index copied system column: {}", e))
            })?;
    }

    Ok(())
}

async fn add_foreign_key(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    link: &Link,
) -> Result<(), Status> {
    let fk_name = foreign_key_name(&link.physical_name);
    let linked_schema = if link.linked_table_global {
        crate::catalog::table_resolution::GLOBAL_SCHEMA_NAME
    } else {
        profile_name
    };
    let alter_sql = format!(
        r#"ALTER TABLE "{}"."{}" ADD CONSTRAINT "{}" FOREIGN KEY ("{}") REFERENCES "{}"."{}"(id)"#,
        profile_name,
        link.source_table_name,
        fk_name,
        link.physical_name,
        linked_schema,
        link.linked_table_name
    );

    sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to add copied foreign key: {}", e)))?;

    Ok(())
}

async fn add_link_version_column(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    link: &Link,
) -> Result<(), Status> {
    let alter_sql = format!(
        r#"ALTER TABLE "{}"."{}" ADD COLUMN "{}" BIGINT"#,
        profile_name,
        link.source_table_name,
        link_version_column_name(&link.physical_name),
    );
    sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to add copied link version: {}", e)))?;
    Ok(())
}

async fn copy_link_projections(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_table_id, target_table_id) in table_id_map {
        let rows = sqlx::query(
            r#"SELECT output.physical_name AS output_physical,
                      link_column.physical_name AS link_physical,
                      source_column.display_name AS source_name
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
               JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
               WHERE output.table_definition_id = $1"#,
        )
        .bind(*source_table_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load copied projections: {error}")))?;
        for row in rows {
            let output_physical: String = row.try_get("output_physical")
                .map_err(|error| crate::error::internal(format!("Invalid projection output: {error}")))?;
            let link_physical: String = row.try_get("link_physical")
                .map_err(|error| crate::error::internal(format!("Invalid projection link: {error}")))?;
            let source_name: String = row.try_get("source_name")
                .map_err(|error| crate::error::internal(format!("Invalid projection source: {error}")))?;
            let result = sqlx::query(
                r#"INSERT INTO table_definition_link_projections
                       (output_column_id, link_column_id, source_column_id)
                   SELECT output.id, copied_link.column_id, copied_source.id
                   FROM table_definition_columns output
                   JOIN table_definition_columns copied_link_column
                     ON copied_link_column.table_definition_id = output.table_definition_id
                    AND copied_link_column.physical_name = $3
                   JOIN table_definition_links copied_link ON copied_link.column_id = copied_link_column.id
                   JOIN table_definition_columns copied_source
                     ON copied_source.table_definition_id = copied_link.linked_table_id
                    AND copied_source.display_name = $4
                   WHERE output.table_definition_id = $1 AND output.physical_name = $2"#,
            )
            .bind(*target_table_id)
            .bind(output_physical)
            .bind(link_physical)
            .bind(source_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to copy link projection: {error}")))?;
            if result.rows_affected() != 1 {
                return Err(crate::error::internal("Copied projection could not resolve its columns"));
            }
        }
    }
    Ok(())
}

async fn create_indexes<'a>(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    columns: &[ColumnMapping],
    indexes: &[String],
    accounting_transfer: bool,
    links: impl Iterator<Item = &'a Link>,
) -> Result<(), Status> {
    for link in links {
        let index_sql = format!(
            r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
            foreign_key_index_name(table_name, &link.physical_name),
            profile_name,
            table_name,
            link.physical_name
        );
        sqlx::query(sqlx::AssertSqlSafe(index_sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to create copied FK index: {}", e)))?;
    }

    if accounting_transfer {
        let column_names = columns
            .iter()
            .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
            .collect::<Vec<_>>();
        for index_sql in accounting_transfer_index_sql(
            profile_name,
            table_name,
            &column_names,
            indexes,
        )? {
            sqlx::query(sqlx::AssertSqlSafe(index_sql))
                .execute(&mut **tx)
                .await
                .map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to create copied accounting transfer index: {}",
                        e
                    ))
                })?;
        }
    }

    for display_name in indexes {
        let column = columns
            .iter()
            .find(|column| &column.display_name == display_name)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Stored index column '{}' not found on table '{}'",
                    display_name, table_name
                ))
            })?;

        let index_sql = format!(
            r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
            column_index_name(table_name, &column.physical_name),
            profile_name,
            table_name,
            column.physical_name
        );
        sqlx::query(sqlx::AssertSqlSafe(index_sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to create copied index: {}", e)))?;
    }

    Ok(())
}

fn parse_indexes(indexes: &Value, table_name: &str) -> Result<Vec<String>, Status> {
    serde_json::from_value(indexes.clone()).map_err(|e| {
        crate::error::internal(format!(
            "Failed to parse indexes for '{}': {}",
            table_name, e
        ))
    })
}

async fn copy_validation_rules(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_id, target_id) in table_id_map {
        sqlx::query(
            r#"
            INSERT INTO table_validation_rules (table_def_id, data_key, config, locked, updated_at)
            SELECT $1, data_key, config, locked, updated_at
            FROM table_validation_rules
            WHERE table_def_id = $2
            "#,
        )
        .bind(*target_id)
        .bind(*source_id)
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to copy validation rules: {}", e)))?;
    }

    Ok(())
}

async fn copy_scripts(
    tx: &mut Transaction<'_, Postgres>,
    source_schema_id: i64,
    target_schema_id: i64,
    table_id_map: &HashMap<i64, i64>,
) -> Result<i32, Status> {
    let rows = sqlx::query(
        r#"
        SELECT
            id,
            table_definitions_id,
            target_table,
            target_column,
            target_column_type,
            script,
            description
        FROM table_scripts
        WHERE schema_id = $1
        ORDER BY id
        "#,
    )
    .bind(source_schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load scripts: {}", e)))?;

    let analyzer = DependencyAnalyzer::new(target_schema_id);
    let mut copied = 0;

    for row in rows {
        let source_table_id = row.get::<i64, _>("table_definitions_id");
        let Some(target_table_id) = table_id_map.get(&source_table_id).copied() else {
            continue;
        };
        let target_table = row.get::<String, _>("target_table");
        let script = row.get::<String, _>("script");

        let new_script_id = sqlx::query(
            r#"
            INSERT INTO table_scripts (
                table_definitions_id,
                target_table,
                target_column,
                target_column_type,
                script,
                description,
                schema_id
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id
            "#,
        )
        .bind(target_table_id)
        .bind(&target_table)
        .bind(row.get::<String, _>("target_column"))
        .bind(row.get::<String, _>("target_column_type"))
        .bind(&script)
        .bind(row.get::<Option<String>, _>("description"))
        .bind(target_schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to copy script: {}", e)))?
        .get::<i64, _>("id");

        let mut dependencies = analyzer
            .analyze_script_dependencies(&script)
            .map_err(Status::from)?;
        analyzer
            .resolve_dependencies(tx, target_table_id, &mut dependencies)
            .await
            .map_err(Status::from)?;
        analyzer
            .save_dependencies(tx, new_script_id, target_table_id, &dependencies)
            .await
            .map_err(Status::from)?;

        copied += 1;
    }

    Ok(copied)
}

fn mapped_table_id(table_id_map: &HashMap<i64, i64>, source_table_id: i64) -> Result<i64, Status> {
    table_id_map.get(&source_table_id).copied().ok_or_else(|| {
        crate::error::internal(format!(
            "Copied profile metadata references missing source table id {}",
            source_table_id
        ))
    })
}
