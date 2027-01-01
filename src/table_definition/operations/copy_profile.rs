use common::field_type::FieldType;
use crate::tables_data::write_transaction;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::db::DatabaseContext;
use crate::ledgers::numeric::provision_quantity_ledger_system_table;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::ColumnDeclaration;
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_exact_identifier, validate_table_identifier,
};
use crate::table_script::DependencyAnalyzer;
use common::money::MoneyRounding;
use common::proto::kompress::table_definition::{
    CopyProfileRequest, CopyProfileResponse,
};
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

mod portable;

pub use portable::{
    export_profile_blueprint, import_profile_blueprint, plan_profile_blueprint_import,
};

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
    default_currency: Option<String>,
    table_kind: crate::table_definition::managed_table::ManagedTableKind,
}

struct ColumnMapping {
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: FieldType,
    rounding: MoneyRounding,
    currency: Option<String>,
    row_currency: common::row_currency::RowCurrency,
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
    mode: common::proto::kompress::table_definition::LinkMode,
    /// The link column in the source profile.
    column_id: i64,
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
    write_transaction::retry(|| copy_profile_attempt(db_pool, request.clone())).await
}

async fn copy_profile_attempt(
    db_pool: &DatabaseContext,
    request: CopyProfileRequest,
) -> Result<CopyProfileResponse, Status> {
    let source_profile_name =
        validate_exact_identifier(&request.source_profile_name, "Source profile name")?;
    let target_profile_name =
        super::post_table_definition::validate_user_profile(&request.target_profile_name)?;
    let selected_table_names = validate_selected_table_names(request.table_names)?;

    if is_reserved_schema(&target_profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-8d205132501c",
        ));
    }

    if source_profile_name == target_profile_name {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6356e84473de",
        ));
    }

    let setup = crate::catalog::shared::read_plan_cache::begin_setup(db_pool).await;
    let mut tx = write_transaction::begin(db_pool).await?;

    match execute_copy_profile(
        &mut tx,
        &source_profile_name,
        &target_profile_name,
        &selected_table_names,
    )
    .await
    {
        Ok(stats) => {
            write_transaction::commit_schema(tx, None, setup.finish().await?).await?;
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
    crate::capabilities::runtime::configuration::lock_configuration(tx).await?;
    let source_schema_id = get_schema_id(tx, source_profile_name)
        .await?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-ea92ba5d939e"))?;

    let (target_schema_id, target_profile_is_new) =
        get_or_create_target_schema(tx, source_schema_id, target_profile_name).await?;
    if !target_profile_is_new {
        crate::capabilities::runtime::configuration::copy_selection(
            tx,
            source_profile_name,
            target_profile_name,
        )
        .await?;
    }

    let source_tables = select_source_tables(
        load_source_tables(tx, source_schema_id).await?,
        selected_table_names,
    )?;
    let mut copies_quantity_ledger = false;
    for table in &source_tables {
        let columns = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns.clone())
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to inspect copied table '{}': {error}",
                    table.table_name
                ))
            })?;
        copies_quantity_ledger |= columns.iter().any(|column| column.quantity_ledger);
    }
    let source_table_ids = source_tables
        .iter()
        .map(|table| table.id)
        .collect::<Vec<_>>();
    crate::capabilities::registry()
        .profile_copy(
            tx,
            crate::capabilities::ProfileCopyPhase::BeforeTables,
            &crate::capabilities::ProfileCopyContext {
                source_schema_id,
                target_schema_id,
                target_profile_name,
                source_table_ids: &source_table_ids,
                table_id_map: &HashMap::new(),
            },
        )
        .await?;
    if target_profile_is_new || copies_quantity_ledger {
        provision_quantity_ledger_system_table(tx, target_schema_id, target_profile_name).await?;
    }
    let mut table_id_map = HashMap::with_capacity(source_tables.len());
    let target_existing_tables = load_target_table_ids(tx, target_schema_id).await?;
    ensure_selected_tables_do_not_exist(&source_tables, &target_existing_tables)?;

    for table in &source_tables {
        let definition = crate::table_definition::managed_table::ManagedTableDefinition {
            schema_id: target_schema_id,
            global: false,
            profile_name: target_profile_name.into(),
            table_name: table.table_name.clone(),
            stored_columns: serde_json::from_value(table.columns.clone())
                .map_err(crate::error::internal)?,
            columns: Vec::new(),
            indexes: parse_indexes(&table.indexes, &table.table_name)?,
            links: Vec::new(),
            default_currency: table.default_currency.clone(),
            row_display_columns: table.row_display_columns.clone(),
            table_kind: table.table_kind,
        };
        let new_id =
            crate::catalog::shared::entries::reserve_catalog_entry(tx, &definition).await?;
        if table.deleted {
            sqlx::query!("UPDATE table_definitions SET deleted = TRUE WHERE id = $1", new_id)
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }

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
        sqlx::query!(
            "UPDATE table_definitions SET root_table_definition_id = $2 WHERE id = $1",
            target_table_id,
            target_root_id,
        )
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
        copy_column_option_aliases(tx, table.id, target_table_id, &columns).await?;
        let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, table.id).await?;
        create_physical_table(
            tx,
            target_profile_name,
            &table.table_name,
            &columns,
            target_table_id,
            &virtual_columns,
        )
        .await?;
    }

    crate::capabilities::registry()
        .profile_copy(
            tx,
            crate::capabilities::ProfileCopyPhase::TablesCreated,
            &crate::capabilities::ProfileCopyContext {
                source_schema_id,
                target_schema_id,
                target_profile_name,
                source_table_ids: &source_table_ids,
                table_id_map: &table_id_map,
            },
        )
        .await?;

    for link in &links {
        let source_id = mapped_table_id(&table_id_map, link.source_table_id)?;
        let linked_id = linked_target_table_id(link, &table_id_map, &target_existing_tables)?;
        // The copy keeps physical names, so the link's column is found by the
        // name it had in the source profile.
        let column_id = sqlx::query_scalar!(
            r#"SELECT id FROM table_definition_columns
               WHERE table_definition_id = $1 AND physical_name = $2"#,
            source_id,
            link.physical_name,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to find copied link column: {}", e)))?
        .ok_or_else(|| {
            crate::error::internal(format!(
                "Copied table '{}' has no column for its link",
                link.source_table_name
            ))
        })?;

        crate::catalog::shared::entries::attach_catalog_link(
            tx,
            source_id,
            column_id,
            &link.physical_name,
            linked_id,
            link.mode,
        )
        .await?;
        // The parent shows the copied child as the source showed it.
        let presentation =
            crate::table_definition::child_references::presentation_of_link(&mut **tx, link.column_id)
                .await?;
        crate::table_definition::child_references::ensure_for_link(
            tx,
            column_id,
            presentation.as_ref(),
        )
        .await?;

        if crate::catalog::shared::link_paths::virtual_columns(tx, link.source_table_id).await?.contains(&link.physical_name) {
            continue;
        }
        crate::table_definition::managed_table::attach_table_relationship(
            tx,
            target_profile_name,
            &link.source_table_name,
            &link.physical_name,
            linked_id,
        )
        .await?;
    }

    copy_link_projections(tx, &table_id_map).await?;
    for table in &source_tables {
        if let Some(recipe) = crate::table_definition::recipe::load(tx, table.id).await? {
            let id = table_id_map[&table.id];
            super::link_conditions::restore(tx, id, &table.table_name, &recipe.columns).await?;
            crate::table_definition::recipe::save(tx, id, &recipe).await?;
        }
    }
    copy_carry_rules(tx, target_profile_name, &source_tables, &table_id_map).await?;
    for (source_table_id, target_table_id) in &table_id_map {
        crate::table_interaction::repo::copy_for_table(&mut **tx, *source_table_id, *target_table_id)
            .await?;
    }
    crate::table_definition::qr_input_config::copy_qr_input_configs(tx, &table_id_map).await?;
    crate::table_definition::ui_helper::copy_ui_helpers(tx, &table_id_map).await?;
    crate::ledgers::posting::copy_tables(
        tx,
        &table_id_map.iter().map(|(source, target)| (*source, *target)).collect::<Vec<_>>(),
    )
    .await?;

    for table in &source_tables {
        let columns = load_column_mappings(tx, table.id).await?;
        let stored_columns = serde_json::from_value::<Vec<ColumnDeclaration>>(table.columns.clone())
            .map_err(|error| crate::error::internal(format!("Failed to parse table columns: {error}")))?;
        let indexes = parse_indexes(&table.indexes, &table.table_name)?;
        let virtual_columns = crate::catalog::shared::link_paths::virtual_columns(tx, table.id).await?;
        create_indexes(
            tx,
            target_profile_name,
            &table.table_name,
            &columns,
            &stored_columns,
            &indexes,
            links.iter().filter(|link| link.source_table_id == table.id && !virtual_columns.contains(&link.physical_name)),
            &virtual_columns,
        )
        .await?;
        let groups = super::unique_groups::load(tx, table.id).await?;
        if !groups.is_empty() {
            super::unique_groups::replace(tx, table_id_map[&table.id], target_profile_name,
                &table.table_name, groups).await?;
        }
    }

    copy_validation_rules(tx, &table_id_map).await?;
    crate::capabilities::registry()
        .profile_copy(
            tx,
            crate::capabilities::ProfileCopyPhase::AfterTables,
            &crate::capabilities::ProfileCopyContext {
                source_schema_id,
                target_schema_id,
                target_profile_name,
                source_table_ids: &source_table_ids,
                table_id_map: &table_id_map,
            },
        )
        .await?;
    let (scripts_copied, script_changes) =
        copy_scripts(tx, source_schema_id, target_schema_id, &table_id_map).await?;
    crate::table_definition::lifecycle_policy::copy_lifecycle_policies(tx, &table_id_map).await?;
    crate::capabilities::registry()
        .profile_copy(
            tx,
            crate::capabilities::ProfileCopyPhase::AfterScripts,
            &crate::capabilities::ProfileCopyContext {
                source_schema_id,
                target_schema_id,
                target_profile_name,
                source_table_ids: &source_table_ids,
                table_id_map: &table_id_map,
            },
        )
        .await?;

    for target_table_id in table_id_map.values() {
        crate::catalog::shared::link_paths::validate_definition(tx, *target_table_id).await?;
    }

    // A whole profile also owns its settings for shared tables. Rebind
    // against the destination after its module tables and aliases exist.
    let actions = sqlx::query_as::<_, (String, bool, Vec<String>, String)>(
        "SELECT d.table_name, h.manual, h.buttons, h.script
         FROM record_version_hooks h JOIN active_table_definitions d ON d.id = h.table_id
         WHERE h.schema_id = $1 AND (h.manual OR cardinality(h.buttons) > 0 OR h.script <> '')
           AND (d.id = ANY($2) OR ($3 AND (d.is_global
               OR EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = d.id))))",
    ).bind(source_schema_id).bind(&source_table_ids).bind(selected_table_names.is_empty())
        .fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    for (name, manual, buttons, script) in actions {
        let table = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx, target_profile_name, &name,
        ).await?;
        let mut config = common::proto::kompress::tables_data::SetRecordVersionPolicyRequest {
            manual, buttons, script, ..Default::default()
        };
        crate::tables_data::operations::record_versions::store_hook(
            tx, target_schema_id, table.table_definition_id, &mut config,
        ).await?;
    }
    script_changes.follow(tx, None).await?;
    Ok(CopyStats {
        tables_copied: source_tables.len() as i32,
        scripts_copied,
        warnings,
    })
}

fn success_message(
    source_profile_name: &str,
    target_profile_name: &str,
    warnings: &[String],
) -> String {
    let mut message = crate::i18n::text_args(
        "server-copy-success",
        &[
            ("source", source_profile_name.to_string()),
            ("target", target_profile_name.to_string()),
        ],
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
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-fbe50bed4fe1",
                &[("v0", format!("{}", table_name))],
            ));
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
            return Err(crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-80b5298f21ac",
                &[("v0", format!("{}", table_name))],
            ));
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
                if target_existing_tables.contains_key(&common::alias::canonical_table_name(
                    &link.linked_table_name,
                )) {
                    warnings.push(crate::i18n::text_args(
                        "server-final-badc21b40bff",
                        &[
                            ("v0", format!("{}", link.source_table_name)),
                            ("v1", format!("{}", link.linked_table_name)),
                        ],
                    ));
                } else {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-c5e244907417",
                        &[
                            ("v0", format!("{}", link.source_table_name)),
                            ("v1", format!("{}", link.linked_table_name)),
                        ],
                    ));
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

    let target_schema_id = sqlx::query_scalar!(
        r#"
        INSERT INTO schemas (name, description, is_active, accounting_currency)
        SELECT $1, description, is_active, accounting_currency
        FROM schemas
        WHERE id = $2
        RETURNING id
        "#,
        target_profile_name,
        source_schema_id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to create target profile: {}", e)))?;

    let source_profile_name =
        crate::catalog::repo::profiles::name_by_id(&mut **tx, source_schema_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(|error| {
                crate::error::internal(format!("Failed to resolve copied module scope: {error}"))
            })?;
    ensure_physical_schema(tx, target_profile_name).await?;
    crate::search::enqueue_shared_rows_for_new_profile(tx, target_profile_name).await?;
    crate::capabilities::runtime::configuration::copy_selection(
        tx,
        &source_profile_name,
        target_profile_name,
    )
    .await?;
    crate::capabilities::registry()
        .profile_copy(
            tx,
            crate::capabilities::ProfileCopyPhase::ProfileCreated,
            &crate::capabilities::ProfileCopyContext {
                source_schema_id,
                target_schema_id,
                target_profile_name,
                source_table_ids: &[],
                table_id_map: &HashMap::new(),
            },
        )
        .await?;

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
    crate::catalog::repo::profiles::id_by_name(&mut **tx, profile_name)
        .await
        .map_err(|e| crate::error::internal(format!("Profile lookup failed: {}", e)))
}

async fn load_target_table_ids(
    tx: &mut Transaction<'_, Postgres>,
    target_schema_id: i64,
) -> Result<HashMap<String, i64>, Status> {
    let rows = sqlx::query!(
        r#"
        SELECT id, table_name
        FROM table_definitions
        WHERE schema_id = $1
        "#,
        target_schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load target tables: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| {
            (
                common::alias::canonical_table_name(&row.table_name),
                row.id,
            )
        })
        .collect())
}

fn ensure_selected_tables_do_not_exist(
    source_tables: &[SourceTable],
    target_existing_tables: &HashMap<String, i64>,
) -> Result<(), Status> {
    for table in source_tables {
        if target_existing_tables
            .contains_key(&common::alias::canonical_table_name(&table.table_name))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-260c3244910f",
                &[("v0", format!("{}", table.table_name))],
            ));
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
        .get(&common::alias::canonical_table_name(
            &link.linked_table_name,
        ))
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
    let rows = sqlx::query!(
        r#"
        SELECT definition.id, definition.table_name, definition.is_global, definition.columns,
               definition.indexes, definition.deleted, definition.row_display_columns, definition.default_currency,
               definition.root_table_definition_id,
               definition.table_kind AS "table_kind: ManagedTableKind"
        FROM table_definitions definition
        WHERE definition.schema_id = $1
          AND (
              definition.table_kind = 'dynamic'
              OR (
                  definition.table_kind = 'system_editable'
                  AND NOT EXISTS (
                      SELECT 1 FROM table_storage_bindings binding
                      WHERE binding.table_definition_id = definition.id
                  )
              )
          )
        ORDER BY definition.id
        "#,
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load source tables: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| SourceTable {
            id: row.id,
            table_name: row.table_name,
            global: row.is_global,
            root_table_definition_id: row.root_table_definition_id,
            columns: row.columns,
            indexes: row.indexes,
            deleted: row.deleted,
            row_display_columns: row.row_display_columns,
            default_currency: row.default_currency,
            table_kind: row.table_kind,
        })
        .collect())
}

async fn load_column_mappings(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Vec<ColumnMapping>, Status> {
    let stored_columns: Vec<ColumnDeclaration> =
        sqlx::query_scalar!("SELECT columns FROM table_definitions WHERE id = $1", table_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Failed to load stored columns: {}", e)))
            .and_then(|value: Value| {
                serde_json::from_value(value).map_err(|e| {
                    crate::error::internal(format!("Failed to parse stored columns: {}", e))
                })
            })?;
    let rows = sqlx::query!(
        r#"
        SELECT ordinal, physical_name, display_name, field_type, rounding, currency,
               currency_column, currency_fill, currency_source_link, currency_source_column,
               generated_from_physical_column, generated_role, hidden_from_forms,
               invoice_template_managed
        FROM table_definition_columns
        WHERE table_definition_id = $1 AND child_link_column_id IS NULL
        ORDER BY ordinal
        "#,
        table_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load column mappings: {}", e)))?;

    rows.into_iter()
        .enumerate()
        .map(|(index, row)| {
            let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type").map_err(crate::error::internal)?;
            let stored = stored_columns
                .get(index)
                .ok_or_else(|| crate::error::internal("Stored column metadata is incomplete"))?;
            Ok(ColumnMapping {
                ordinal: row.ordinal,
                physical_name: row.physical_name,
                display_name: row.display_name,
                field_type,
                rounding: row.rounding.parse::<MoneyRounding>().map_err(
                    |error| crate::error::internal(format!("Invalid column rounding: {error}")),
                )?,
                currency: row.currency,
                row_currency: crate::column_types::row_currency::decode(
                    row.currency_column,
                    row.currency_fill,
                    row.currency_source_link,
                    row.currency_source_column,
                )
                .map_err(crate::error::internal)?,
                generated_from_physical_column: row.generated_from_physical_column,
                generated_role: row.generated_role,
                hidden_from_forms: row.hidden_from_forms,
                invoice_template_managed: row.invoice_template_managed,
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
    crate::catalog::shared::entries::insert_catalog_columns(
        tx,
        target_table_id,
        &managed_columns(columns),
    )
    .await?;
    Ok(())
}

async fn copy_column_option_aliases(
    tx: &mut Transaction<'_, Postgres>,
    source_table_id: i64,
    target_table_id: i64,
    columns: &[ColumnMapping],
) -> Result<(), Status> {
    let editable = columns.iter()
        .filter(|column| crate::column_types::registry::program_options(&column.field_type).is_none())
        .map(|column| column.physical_name.clone())
        .collect::<Vec<_>>();
    sqlx::query!(
        r#"INSERT INTO column_option_value_aliases
               (column_id, canonical_value, display_alias, canonical_display_alias)
           SELECT target_column.id, alias.canonical_value, alias.display_alias,
                  alias.canonical_display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns source_column ON source_column.id = alias.column_id
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = $2
            AND target_column.physical_name = source_column.physical_name
           WHERE source_column.table_definition_id = $1 AND source_column.physical_name = ANY($3)"#,
        source_table_id,
        target_table_id,
        &editable,
    )
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to copy option aliases: {error}")))?;
    Ok(())
}

async fn load_links(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<Vec<Link>, Status> {
    let rows = sqlx::query!(
        r#"
        SELECT
            tdl.column_id, tdl.source_table_id, tdl.mode,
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
        schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load table links: {}", e)))?;

    Ok(rows
        .into_iter()
        .map(|row| Ok(Link {
            mode: common::proto::kompress::table_definition::LinkMode::try_from(i32::from(row.mode))
                .map_err(crate::error::internal)?,
            column_id: row.column_id,
            source_table_id: row.source_table_id,
            source_table_name: row.source_table_name,
            linked_table_id: row.linked_table_id,
            physical_name: row.physical_name,
            linked_table_name: row.linked_table_name,
            linked_table_global: row.linked_table_global,
        }))
        .collect::<Result<Vec<_>, Status>>()?)
}

fn managed_columns(
    columns: &[ColumnMapping],
) -> Vec<crate::table_definition::managed_table::ManagedColumnDefinition> {
    columns
        .iter()
        .map(
            |column| crate::table_definition::managed_table::ManagedColumnDefinition {
                virtual_value: false,
                ordinal: column.ordinal,
                physical_name: column.physical_name.clone(),
                display_name: column.display_name.clone(),
                field_type: column.field_type.clone(),
                rounding: column.rounding,
                currency: column.currency.clone(),
                row_currency: column.row_currency.clone(),
                required: false,
                quantity_ledger: column.quantity_ledger,
                boolean_ledger: column.boolean_ledger,
                generated_from_physical_column: column.generated_from_physical_column.clone(),
                generated_role: column.generated_role.clone(),
                hidden_from_forms: column.hidden_from_forms,
                invoice_template_managed: column.invoice_template_managed,
            },
        )
        .collect()
}

async fn create_physical_table(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    columns: &[ColumnMapping],
    table_definition_id: i64,
    virtual_columns: &HashSet<String>,
) -> Result<(), Status> {
    let mut definitions = managed_columns(columns);
    for column in &mut definitions {
        column.virtual_value = virtual_columns.contains(&column.physical_name);
    }
    crate::table_definition::managed_table::create_table_storage(
        tx,
        profile_name,
        table_name,
        &definitions,
        table_definition_id,
    )
    .await?;
    Ok(())
}

async fn add_foreign_key(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    link: &Link,
) -> Result<(), Status> {
    crate::table_definition::managed_table::attach_table_relationship(
        tx,
        profile_name,
        &link.source_table_name,
        &link.physical_name,
        link.linked_table_id,
    )
    .await?;
    Ok(())
}

async fn copy_link_projections(
    tx: &mut Transaction<'_, Postgres>,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    for (source_table_id, target_table_id) in table_id_map {
        let rows = sqlx::query!(
            r#"SELECT output.physical_name AS output_physical,
                      link_column.physical_name AS link_physical,
                      source_column.display_name AS source_name, projection.mode, projection.overridable
               FROM table_definition_link_projections projection
               JOIN table_definition_columns output ON output.id = projection.output_column_id
               JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
               JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
               WHERE output.table_definition_id = $1"#,
            *source_table_id,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to load copied projections: {error}")))?;
        for row in rows {
            let result = sqlx::query!(
                r#"INSERT INTO table_definition_link_projections
                       (output_column_id, link_column_id, source_column_id, mode, overridable)
                   SELECT output.id, copied_link.column_id, copied_source.id, $5, $6
                   FROM table_definition_columns output
                   JOIN table_definition_columns copied_link_column
                     ON copied_link_column.table_definition_id = output.table_definition_id
                    AND copied_link_column.physical_name = $3
                   JOIN table_definition_links copied_link ON copied_link.column_id = copied_link_column.id
                   JOIN table_definition_columns copied_source
                     ON copied_source.table_definition_id = copied_link.linked_table_id
                    AND copied_source.display_name = $4
                   WHERE output.table_definition_id = $1 AND output.physical_name = $2"#,
                *target_table_id,
                row.output_physical,
                row.link_physical,
                row.source_name,
                row.mode,
                row.overridable,
            )
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to copy link projection: {error}")))?;
            if result.rows_affected() != 1 {
                return Err(crate::error::internal(
                    "Copied projection could not resolve its columns",
                ));
            }
        }
    }
    Ok(())
}

async fn copy_carry_rules(
    tx: &mut Transaction<'_, Postgres>,
    target_profile_name: &str,
    source_tables: &[SourceTable],
    table_id_map: &HashMap<i64, i64>,
) -> Result<(), Status> {
    let source_ids = table_id_map.keys().copied().collect::<Vec<_>>();
    let copied = source_tables.iter().map(|table| table.table_name.as_str()).collect::<HashSet<_>>();
    let rules = crate::table_definition::carry_rules::load(&mut **tx, &source_ids, None).await?;
    for (source_id, mut transfers) in rules {
        // A child rule opens a record in its child table, so it is copied only with that table.
        transfers.retain(|transfer| match &transfer.destination {
            common::carry::CarryDestination::Child { table, .. } => copied.contains(table.as_str()),
            _ => true,
        });
        let target_id = mapped_table_id(table_id_map, source_id)?;
        crate::table_definition::carry_rules::replace(tx, target_id, target_profile_name, &transfers).await?;
    }
    Ok(())
}

async fn create_indexes<'a>(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    columns: &[ColumnMapping],
    stored_columns: &[ColumnDeclaration],
    indexes: &[String],
    links: impl Iterator<Item = &'a Link>,
    virtual_columns: &HashSet<String>,
) -> Result<(), Status> {
    let links = links
        .map(|link| {
            let alias = columns
                .iter()
                .find(|column| column.physical_name == link.physical_name)
                .ok_or_else(|| crate::error::internal("Link column is missing"))?
                .display_name
                .clone();
            Ok((link.linked_table_id, alias))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let mut definitions = managed_columns(columns);
    for column in &mut definitions {
        column.virtual_value = virtual_columns.contains(&column.physical_name);
    }
    let definition = crate::table_definition::managed_table::ManagedTableDefinition {
        schema_id: 0,
        profile_name: profile_name.into(),
        table_name: table_name.into(),
        global: profile_name == GLOBAL_SCHEMA_NAME,
        default_currency: None,
        stored_columns: stored_columns.to_vec(),
        columns: definitions,
        indexes: indexes.to_vec(),
        links,
        row_display_columns: Vec::new(),
        table_kind: crate::table_definition::managed_table::ManagedTableKind::Dynamic,
    };
    crate::table_definition::managed_table::finalize_table_indexes(tx, &definition).await?;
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
        let rules = sqlx::query!(
            "SELECT data_key, config, locked FROM table_validation_rules WHERE table_def_id = $1 ORDER BY data_key",
            source_id,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for rule in rules {
            crate::table_validation::repo::restore_field_validation(
                tx,
                *target_id,
                &rule.data_key,
                rule.config,
                rule.locked,
                crate::table_validation::repo::RequiredSettingSource::Unchanged,
            )
            .await?;
        }
    }

    Ok(())
}

async fn copy_scripts(
    tx: &mut Transaction<'_, Postgres>,
    source_schema_id: i64,
    target_schema_id: i64,
    table_id_map: &HashMap<i64, i64>,
) -> Result<(i32, crate::table_script::operations::post::ScriptChanges), Status> {
    let rows = sqlx::query!(
        r#"
        SELECT
            id,
            table_definitions_id,
            target_table,
            target_column,
            target_column_type,
            script,
            description,
            display_equation,
            enforcement
        FROM table_scripts
        WHERE schema_id = $1
        ORDER BY id
        "#,
        source_schema_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to load scripts: {}", e)))?;

    let mut copied = 0;
    let mut changes = crate::table_script::operations::post::ScriptChanges::default();
    for row in rows {
        let source_table_id = row.table_definitions_id;
        let Some(table_definition_id) = table_id_map.get(&source_table_id).copied() else {
            continue;
        };
        crate::table_script::operations::post::store_table_script(
            tx,
            crate::table_script::operations::post::ScriptDefinition {
                table_definition_id,
                target_column: row.target_column,
                script: row.script,
                description: row.description,
                display_equation: row.display_equation,
                enforcement: common::blueprint::ScriptEnforcement::try_from(
                    row.enforcement,
                )
                .map_err(crate::error::internal)?,
            },
            crate::table_script::operations::post::ScriptWritePolicy::RestoreMissing,
            &mut changes,
        )
        .await?;
        copied += 1;
    }
    crate::table_script::ledger_sources::validate(tx, target_schema_id).await?;

    Ok((copied, changes))
}

fn mapped_table_id(table_id_map: &HashMap<i64, i64>, source_table_id: i64) -> Result<i64, Status> {
    table_id_map.get(&source_table_id).copied().ok_or_else(|| {
        crate::error::internal(format!(
            "Copied profile metadata references missing source table id {}",
            source_table_id
        ))
    })
}
