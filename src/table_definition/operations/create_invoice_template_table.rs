use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::komp_ac::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, CreateInvoiceTemplateTableRequest,
    CreateInvoiceTemplateTableResponse, GeneratedInvoiceTemplateTable, MoneyRounding,
    PostTableDefinitionRequest,
};
use regex::Regex;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use tonic::Status;

use super::post_table_definition::{execute_table_definition, prepare_table_definition};
use super::add_table_columns::{execute_add_columns, prepare_add_columns};

const CONTRACT_NAME: &str = "komp_ac_fields";

pub async fn create_invoice_template_table(
    db_pool: &PgPool,
    request: CreateInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    let selected_template_name = request.template_name.trim();
    if selected_template_name.is_empty() {
        return Err(Status::invalid_argument("Template name is required"));
    }
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower(btrim($1)), 0))")
        .bind(selected_template_name)
        .execute(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock Typst template: {error}")))?;
    let template = load_global_template(&mut tx, selected_template_name).await?;
    if canonical_table_name(&template.input_table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        return Err(Status::failed_precondition(
            "custom_exchange_rates must be created with CreateCustomExchangeRatesTable",
        ));
    }
    let profile_name = request.profile_name.clone();
    let root_table_name = template.input_table_name.clone();
    let catalog = load_profile_catalog_in_tx(&mut tx, &request.profile_name).await?;
    let table_requests = table_requests_from_template(
        InvoiceTemplateDefinition {
            profile_name: request.profile_name,
            table_name: template.input_table_name.clone(),
            typst_source: template.source_code.clone(),
            row_display_columns: request.row_display_columns,
        },
        &catalog,
    )?;
    let prepared = table_requests
        .into_iter()
        .map(|table| {
            let GeneratedTableRequest {
                table_name,
                collection_path,
                parent_table_name,
                request,
            } = table;
            if canonical_table_name(&table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
                return Err(Status::failed_precondition(
                    "custom_exchange_rates must be created with CreateCustomExchangeRatesTable",
                ));
            }
            let template_columns = request
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>();
            let definition = prepare_table_definition(request)?;
            Ok((table_name, collection_path, parent_table_name, template_columns, definition))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let mut tables = Vec::with_capacity(prepared.len());
    for (table_name, collection_path, parent_table_name, template_columns, definition) in prepared {
        let result = match execute_table_definition(&mut tx, definition).await {
            Ok(result) => result,
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error);
            }
        };
        mark_invoice_template_columns(&mut tx, &profile_name, &table_name, &template_columns)
            .await?;
        tables.push(GeneratedInvoiceTemplateTable {
            table_name,
            collection_path: collection_path.unwrap_or_default(),
            parent_table_name: parent_table_name.unwrap_or_default(),
            sql: result.sql,
        });
    }
    // The generated tables are one thing to a user and one thing to the
    // permission system: a grant on the root covers every child. Record that
    // relationship, since it is otherwise only known while generating.
    let child_table_names: Vec<String> = tables
        .iter()
        .filter(|table| !table.collection_path.is_empty())
        .map(|table| table.table_name.clone())
        .collect();

    if !child_table_names.is_empty()
        && let Err(error) = link_children_to_root(
            &mut tx,
            &profile_name,
            &root_table_name,
            &child_table_names,
        )
        .await
    {
        let _ = tx.rollback().await;
        return Err(error);
    }

    let root_table_definition_id = sqlx::query_scalar::<_, i64>(
        r#"SELECT definition.id
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.table_name = $2"#,
    )
    .bind(&profile_name)
    .bind(&root_table_name)
    .fetch_one(&mut *tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to resolve enabled template root table: {error}"))
    })?;
    let enabled_table = qualified(
        &profile_name,
        crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME,
    );
    let enable_sql = format!(
        "INSERT INTO {enabled_table} \
         (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id) \
         VALUES ($1, $2, $3, $4, $5)"
    );
    sqlx::query(sqlx::AssertSqlSafe(enable_sql))
        .bind(template.template_id)
        .bind(template.version_id)
        .bind(&template.template_name)
        .bind(&template.input_table_name)
        .bind(root_table_definition_id)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to enable invoice template: {error}"))
        })?;

    tx.commit()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit transaction: {error}")))?;
    Ok(CreateInvoiceTemplateTableResponse {
        success: true,
        tables,
    })
}

struct GlobalTemplateVersion {
    template_id: i64,
    version_id: i64,
    template_name: String,
    input_table_name: String,
    source_code: String,
}

async fn load_global_template(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    template_name: &str,
) -> Result<GlobalTemplateVersion, Status> {
    sqlx::query_as::<_, (i64, i64, String, String, String)>(
        r#"SELECT template.id, version_row.id, template.template_name,
                  template.input_table_name, version_row.source_code
           FROM typst_templates template
           JOIN LATERAL (
               SELECT id, source_code
               FROM typst_template_versions
               WHERE template_id = template.id
               ORDER BY version DESC
               LIMIT 1
           ) version_row ON TRUE
           WHERE template.canonical_template_name = lower(btrim($1))"#,
    )
    .bind(template_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load Typst template: {error}")))?
    .map(|row| GlobalTemplateVersion {
        template_id: row.0,
        version_id: row.1,
        template_name: row.2,
        input_table_name: row.3,
        source_code: row.4,
    })
    .ok_or_else(|| Status::not_found(format!("Typst template '{template_name}' was not found")))
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
}

async fn mark_invoice_template_columns(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    table_name: &str,
    column_names: &[String],
) -> Result<(), Status> {
    if column_names.is_empty() {
        return Ok(());
    }
    let canonical_names = column_names
        .iter()
        .map(|name| canonical_alias(name))
        .collect::<Vec<_>>();
    let updated = sqlx::query(
        r#"UPDATE table_definition_columns column_mapping
           SET invoice_template_managed = TRUE
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE column_mapping.table_definition_id = definition.id
             AND profile.name = $1
             AND definition.canonical_table_name = lower($2)
             AND column_mapping.canonical_display_name = ANY($3)"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(&canonical_names)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to mark invoice-template columns: {error}"))
    })?
    .rows_affected();
    if updated as usize != canonical_names.len() {
        return Err(crate::error::internal(format!(
            "Invoice template generated {} columns for '{}.{}' but marked {updated}",
            canonical_names.len(), profile_name, table_name
        )));
    }
    Ok(())
}

async fn reconcile_invoice_template_columns(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    table_name: &str,
    desired_columns: &[String],
) -> Result<(), Status> {
    let canonical_names = desired_columns
        .iter()
        .map(|name| canonical_alias(name))
        .collect::<Vec<_>>();
    let changed = sqlx::query(
        r#"UPDATE table_definition_columns column_mapping
           SET hidden_from_forms = NOT (column_mapping.canonical_display_name = ANY($3))
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE column_mapping.table_definition_id = definition.id
             AND profile.name = $1
             AND definition.canonical_table_name = lower($2)
             AND column_mapping.invoice_template_managed = TRUE
             AND column_mapping.hidden_from_forms IS DISTINCT FROM
                 NOT (column_mapping.canonical_display_name = ANY($3))"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .bind(&canonical_names)
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to reconcile invoice-template columns: {error}"))
    })?
    .rows_affected();
    if changed > 0 {
        sqlx::query("UPDATE table_definitions SET columns = columns WHERE id = (\
            SELECT definition.id FROM table_definitions definition \
            JOIN schemas profile ON profile.id = definition.schema_id \
            WHERE profile.name = $1 AND definition.canonical_table_name = lower($2))")
            .bind(profile_name)
            .bind(table_name)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to revise invoice-template table: {error}"))
            })?;
    }
    Ok(())
}

async fn load_invoice_template_family_tables(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    root_table_name: &str,
) -> Result<Vec<String>, Status> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT member.table_name
           FROM table_definitions root
           JOIN schemas profile ON profile.id = root.schema_id
           JOIN table_definitions member
             ON member.id = root.id OR member.root_table_definition_id = root.id
           WHERE profile.name = $1
             AND root.canonical_table_name = lower($2)
             AND root.deleted = FALSE
             AND member.deleted = FALSE"#,
    )
    .bind(profile_name)
    .bind(root_table_name)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load invoice-template table family: {error}"))
    })
}

fn quote_identifier(identifier: &str) -> String {
    format!(r#""{}""#, identifier.replace('"', "\"\""))
}

async fn link_children_to_root(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    root_table_name: &str,
    child_table_names: &[String],
) -> Result<(), Status> {
    let linked = sqlx::query(
        r#"
        UPDATE table_definitions child
        SET root_table_definition_id = root.id
        FROM table_definitions root
        JOIN schemas schema ON schema.id = root.schema_id
        WHERE schema.name = $1
          AND root.table_name = $2
          AND child.schema_id = root.schema_id
          AND child.table_name = ANY($3)
        "#,
    )
    .bind(profile_name)
    .bind(root_table_name)
    .bind(child_table_names)
    .execute(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to record table family: {error}")))?
    .rows_affected();

    if linked as usize != child_table_names.len() {
        return Err(crate::error::internal(
            "Failed to record the generated table family completely",
        ));
    }

    Ok(())
}

#[derive(Debug)]
struct GeneratedTableRequest {
    table_name: String,
    collection_path: Option<String>,
    parent_table_name: Option<String>,
    request: PostTableDefinitionRequest,
}

#[derive(Debug)]
struct InvoiceTemplateDefinition {
    profile_name: String,
    table_name: String,
    typst_source: String,
    row_display_columns: Vec<String>,
}

#[derive(Debug)]
struct TableScope {
    collection_path: Option<String>,
    parent_collection_path: Option<String>,
    fields: Vec<String>,
}

type ProfileCatalog = HashMap<String, HashSet<String>>;

fn table_requests_from_template(
    request: InvoiceTemplateDefinition,
    catalog: &ProfileCatalog,
) -> Result<Vec<GeneratedTableRequest>, Status> {
    let fields = parse_contract(&request.typst_source)?;
    let scopes = group_fields_by_scope(fields)?;
    let mut table_names = HashMap::new();
    table_names.insert(None, request.table_name.clone());
    for scope in scopes.iter().skip(1) {
        let collection_path = scope.collection_path.as_ref().expect("child scope");
        table_names.insert(
            scope.collection_path.clone(),
            child_table_name(&request.table_name, collection_path),
        );
    }
    let mut result = Vec::with_capacity(scopes.len());
    for scope in scopes {
        let table_name = table_names
            .get(&scope.collection_path)
            .expect("scope table name")
            .clone();
        let parent_table_name = scope.collection_path.as_ref().map(|_| {
            table_names
                .get(&scope.parent_collection_path)
                .expect("parent scope table name")
                .clone()
        });
        let table_request = table_request_for_scope(
            &request,
            &table_name,
            parent_table_name.as_deref(),
            scope.fields,
            catalog,
        )?;
        result.push(GeneratedTableRequest {
            table_name,
            collection_path: scope.collection_path,
            parent_table_name,
            request: table_request,
        });
    }
    Ok(result)
}

fn group_fields_by_scope(fields: Vec<String>) -> Result<Vec<TableScope>, Status> {
    let mut scopes = vec![TableScope {
        collection_path: None,
        parent_collection_path: None,
        fields: Vec::new(),
    }];
    let mut scope_indexes = HashMap::from([(None, 0_usize)]);
    let mut paths = HashSet::new();
    for path in fields {
        if path.trim().is_empty() {
            return Err(Status::invalid_argument(
                "Invoice template field path cannot be empty",
            ));
        }
        if !paths.insert(path.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate invoice template field path '{path}'"
            )));
        }
        if path.ends_with("[]") {
            return Err(Status::invalid_argument(format!(
                "Invoice template field path '{path}' names a collection, not a field inside it"
            )));
        }
        let collection_paths = collection_paths(&path)?;
        let mut parent_collection_path = None;
        for collection_path in &collection_paths {
            let key = Some(collection_path.clone());
            if !scope_indexes.contains_key(&key) {
                let index = scopes.len();
                scopes.push(TableScope {
                    collection_path: key.clone(),
                    parent_collection_path: parent_collection_path.clone(),
                    fields: Vec::new(),
                });
                scope_indexes.insert(key, index);
            }
            parent_collection_path = Some(collection_path.clone());
        }
        let scope_key = collection_paths.last().cloned();
        let index = *scope_indexes.get(&scope_key).expect("field scope");
        scopes[index].fields.push(path);
    }
    Ok(scopes)
}

fn collection_paths(path: &str) -> Result<Vec<String>, Status> {
    let segments = path.split('.').collect::<Vec<_>>();
    if segments.iter().any(|segment| segment.is_empty()) {
        return Err(Status::invalid_argument(format!(
            "Invoice template field path '{path}' contains an empty segment"
        )));
    }
    let mut prefix = Vec::new();
    let mut collections = Vec::new();
    for segment in segments {
        prefix.push(segment);
        if segment.ends_with("[]") {
            if segment == "[]" || segment.trim_end_matches("[]").contains(['[', ']']) {
                return Err(Status::invalid_argument(format!(
                    "Invoice template field path '{path}' has an invalid collection segment"
                )));
            }
            collections.push(prefix.join("."));
        } else if segment.contains(['[', ']']) {
            return Err(Status::invalid_argument(format!(
                "Invoice template field path '{path}' has invalid array syntax"
            )));
        }
    }
    Ok(collections)
}

fn child_table_name(root_table_name: &str, collection_path: &str) -> String {
    let suffix = collection_path
        .split('.')
        .map(|segment| segment.trim_end_matches("[]"))
        .collect::<Vec<_>>()
        .join("_");
    format!("{root_table_name}_{suffix}")
}

fn table_request_for_scope(
    request: &InvoiceTemplateDefinition,
    table_name: &str,
    parent_table_name: Option<&str>,
    fields: Vec<String>,
    catalog: &ProfileCatalog,
) -> Result<PostTableDefinitionRequest, Status> {
    // A link is a column, so the generated table names each one after the table
    // it points at -- the only name a template gives us to work with.
    let mut columns = Vec::new();
    let mut column_names = HashSet::new();
    let mut linked_tables = HashSet::new();
    let link_column = |linked_table: &str, required: bool| ColumnDefinition {
        name: linked_table.to_string(),
        field_type: format!("link({linked_table})"),
        rounding: MoneyRounding::None.into(),
        quantity_ledger: false,
        boolean_ledger: 0,
        currency: String::new(),
        required,
    };
    if let Some(parent_table_name) = parent_table_name {
        linked_tables.insert(parent_table_name.to_string());
        column_names.insert(parent_table_name.to_string());
        columns.push(link_column(parent_table_name, true));
    }
    for path in fields {
        let column = default_column_name(&path).to_string();
        let reference_table = reference_table_for_path(&path, catalog);
        if let Some(reference_table) = reference_table {
            if linked_tables.insert(reference_table.clone()) {
                if !column_names.insert(reference_table.clone()) {
                    return Err(Status::invalid_argument(format!(
                        "Invoice field column '{reference_table}' collides with the link to that table"
                    )));
                }
                columns.push(link_column(&reference_table, false));
            }
            continue;
        }

        if !column_names.insert(column.clone()) {
            return Err(Status::invalid_argument(format!(
                "More than one invoice field generates local column '{column}'"
            )));
        }
        columns.push(ColumnDefinition {
            name: column.clone(),
            field_type: "text".to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            boolean_ledger: 0,
            currency: String::new(),
            required: false,
        });
    }

    Ok(PostTableDefinitionRequest {
        table_name: table_name.to_string(),
        columns,
        indexes: Vec::new(),
        profile_name: request.profile_name.clone(),
        accounting_currency: String::new(),
        rate_source_id: String::new(),
        foreign_currencies: Vec::new(),
        global: false,
        row_display_columns: if parent_table_name.is_some() {
            Vec::new()
        } else {
            request.row_display_columns.clone()
        },
        // A template declares plain columns, so nothing here is generated and
        // there is nothing to rename.
        generated_aliases: Vec::new(),
    })
}

pub(crate) fn parse_contract(source: &str) -> Result<Vec<String>, Status> {
    let fields = parse_path_declaration(source)?;
    if fields.is_empty() {
        return Err(Status::invalid_argument(format!(
            "'{CONTRACT_NAME}' must declare at least one field"
        )));
    }
    let mut unique_fields = HashSet::new();
    for path in &fields {
        if !unique_fields.insert(path.clone()) {
            return Err(Status::invalid_argument(format!(
                "Duplicate invoice template field path '{path}'"
            )));
        }
    }

    Ok(fields)
}

/// Applies a newly published template version to every profile that enabled the
/// template. Missing columns are appended through the same operation as the
/// admin API; removed template-owned fields remain stored but are hidden from
/// forms, reintroduced fields become visible again, and new collection scopes
/// create their required child tables.
pub(crate) async fn rollout_template_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    template_id: i64,
    version_id: i64,
    input_table_name: &str,
    typst_source: &str,
) -> Result<(), Status> {
    let profiles = sqlx::query_scalar::<_, String>(
        r#"SELECT profile.name
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE definition.table_kind = 'system'
             AND definition.table_name = 'enabled_invoice_templates'
             AND definition.deleted = FALSE
           ORDER BY profile.id"#,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to find template-enabled profiles: {error}"))
    })?;

    for profile_name in profiles {
        let enabled_table = qualified(
            &profile_name,
            crate::document_data::ENABLED_INVOICE_TEMPLATES_TABLE_NAME,
        );
        let enabled_sql = format!(
            "SELECT EXISTS (SELECT 1 FROM {enabled_table} WHERE template_id = $1)"
        );
        let enabled = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(enabled_sql))
            .bind(template_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to inspect template enablement for profile '{profile_name}': {error}"
                ))
            })?;
        if !enabled {
            continue;
        }

        let catalog = load_profile_catalog_in_tx(tx, &profile_name).await?;
        let requests = table_requests_from_template(
            InvoiceTemplateDefinition {
                profile_name: profile_name.clone(),
                table_name: input_table_name.to_string(),
                typst_source: typst_source.to_string(),
                row_display_columns: Vec::new(),
            },
            &catalog,
        )?;
        let mut child_table_names = Vec::new();
        let mut generated_table_names = HashSet::new();
        for generated in requests {
            let table_name = generated.table_name;
            generated_table_names.insert(canonical_table_name(&table_name));
            if generated.collection_path.is_some() {
                child_table_names.push(table_name.clone());
            }
            let desired_columns = generated
                .request
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect::<Vec<_>>();
            let existing_columns = load_table_columns_in_tx(tx, &profile_name, &table_name)
                .await?;
            match existing_columns {
                Some(existing_columns) => {
                    let existing = existing_columns
                        .iter()
                        .map(|column| common::alias::canonical_alias(&column.name))
                        .collect::<HashSet<_>>();
                    let missing = generated
                        .request
                        .columns
                        .into_iter()
                        .filter(|column| {
                            !existing.contains(&common::alias::canonical_alias(&column.name))
                        })
                        .collect::<Vec<_>>();
                    if !missing.is_empty() {
                        let missing_names = missing
                            .iter()
                            .map(|column| column.name.clone())
                            .collect::<Vec<_>>();
                        let prepared = prepare_add_columns(AddTableColumnsRequest {
                            profile_name: profile_name.clone(),
                            table_name: table_name.clone(),
                            columns: missing,
                            indexes: Vec::new(),
                            generated_aliases: Vec::new(),
                        })?;
                        execute_add_columns(tx, prepared).await?;
                        mark_invoice_template_columns(
                            tx,
                            &profile_name,
                            &table_name,
                            &missing_names,
                        )
                        .await?;
                    }
                }
                None => {
                    let prepared = prepare_table_definition(generated.request)?;
                    execute_table_definition(tx, prepared).await?;
                    mark_invoice_template_columns(
                        tx,
                        &profile_name,
                        &table_name,
                        &desired_columns,
                    )
                    .await?;
                }
            }
            reconcile_invoice_template_columns(
                tx,
                &profile_name,
                &table_name,
                &desired_columns,
            )
            .await?;
        }
        if !child_table_names.is_empty() {
            link_children_to_root(tx, &profile_name, input_table_name, &child_table_names).await?;
        }
        for family_table in
            load_invoice_template_family_tables(tx, &profile_name, input_table_name).await?
        {
            if !generated_table_names.contains(&canonical_table_name(&family_table)) {
                reconcile_invoice_template_columns(tx, &profile_name, &family_table, &[]).await?;
            }
        }
        let update_sql = format!(
            "UPDATE {enabled_table} SET applied_template_version_id = $2 WHERE template_id = $1"
        );
        let updated = sqlx::query(sqlx::AssertSqlSafe(update_sql))
            .bind(template_id)
            .bind(version_id)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to advance template version for profile '{profile_name}': {error}"
                ))
            })?
            .rows_affected();
        if updated != 1 {
            return Err(crate::error::internal(format!(
                "Template version rollout did not update profile '{profile_name}'"
            )));
        }
    }
    Ok(())
}

async fn load_table_columns_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
    table_name: &str,
) -> Result<Option<Vec<ColumnDefinition>>, Status> {
    let columns = sqlx::query_scalar::<_, serde_json::Value>(
        r#"SELECT definition.columns
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1
             AND definition.canonical_table_name = lower($2)
             AND definition.deleted = FALSE"#,
    )
    .bind(profile_name)
    .bind(table_name)
    .fetch_optional(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load table columns: {error}")))?;
    columns
        .map(|columns| {
            serde_json::from_value(columns).map_err(|error| {
                crate::error::internal(format!("Failed to parse table columns: {error}"))
            })
        })
        .transpose()
}

async fn load_profile_catalog_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    profile_name: &str,
) -> Result<ProfileCatalog, Status> {
    use sqlx::Row;

    let rows = sqlx::query(
        r#"SELECT definition.table_name, definition.columns
           FROM table_definitions definition
           JOIN schemas profile ON profile.id = definition.schema_id
           WHERE profile.name = $1 AND definition.deleted = FALSE"#,
    )
    .bind(profile_name)
    .fetch_all(&mut **tx)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load profile catalog: {error}")))?;
    let mut catalog = ProfileCatalog::new();
    for row in rows {
        let table_name: String = row
            .try_get("table_name")
            .map_err(|error| crate::error::internal(format!("Failed to read table name: {error}")))?;
        let columns: serde_json::Value = row
            .try_get("columns")
            .map_err(|error| crate::error::internal(format!("Failed to read columns: {error}")))?;
        let columns = serde_json::from_value::<Vec<ColumnDefinition>>(columns)
            .map_err(|error| crate::error::internal(format!("Failed to parse columns: {error}")))?;
        let mut column_names = columns
            .into_iter()
            .map(|column| column.name)
            .collect::<HashSet<_>>();
        column_names.insert("id".to_string());
        catalog.insert(
            table_name,
            column_names,
        );
    }
    Ok(catalog)
}

fn parse_path_declaration(source: &str) -> Result<Vec<String>, Status> {
    let declaration = Regex::new(r"#let\s+komp_ac_fields\s*=")
        .map_err(|error| crate::error::internal(format!("Failed to build contract parser: {error}")))?;
    let matches = declaration.find_iter(source).collect::<Vec<_>>();
    let matched = match matches.as_slice() {
        [matched] => *matched,
        [] => {
            return Err(Status::invalid_argument(format!(
                "Typst template has no '#let {CONTRACT_NAME} = (...)' declaration"
            )));
        }
        _ => {
            return Err(Status::invalid_argument(format!(
                "Typst template has more than one '{CONTRACT_NAME}' declaration"
            )));
        }
    };
    let mut parser = ContractParser::new(&source[matched.end()..]);
    parser.parse_string_list()
}

fn default_column_name(path: &str) -> &str {
    path.rsplit('.')
        .next()
        .unwrap_or(path)
        .trim_end_matches("[]")
}

fn reference_table_for_path(path: &str, catalog: &ProfileCatalog) -> Option<String> {
    let mut segments = path.split('.').collect::<Vec<_>>();
    let column = segments.pop()?;
    let table = segments.pop()?.trim_end_matches("[]");
    catalog
        .get(table)
        .is_some_and(|columns| columns.contains(column))
        .then(|| table.to_string())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Text(String),
    Ident(String),
    LParen,
    RParen,
    Colon,
    Comma,
}

struct ContractParser<'a> {
    lexer: ContractLexer<'a>,
    lookahead: Option<Token>,
}

impl<'a> ContractParser<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            lexer: ContractLexer::new(input),
            lookahead: None,
        }
    }

    fn parse_string_list(&mut self) -> Result<Vec<String>, Status> {
        self.expect(Token::LParen)?;
        let mut paths = Vec::new();
        loop {
            if self.peek()? == Some(&Token::RParen) {
                self.next()?;
                return Ok(paths);
            }
            let path = match self.next()? {
                Some(Token::Text(path)) => path,
                token => {
                    return Err(contract_syntax_error("expected a quoted field path", token));
                }
            };
            paths.push(path);
            match self.peek()? {
                Some(Token::Comma) => {
                    self.next()?;
                }
                Some(Token::RParen) => {}
                token => {
                    return Err(contract_syntax_error(
                        "expected ',' or ')' after a value",
                        token.cloned(),
                    ));
                }
            }
        }
    }

    fn expect(&mut self, expected: Token) -> Result<(), Status> {
        let actual = self.next()?;
        if actual.as_ref() == Some(&expected) {
            Ok(())
        } else {
            Err(contract_syntax_error(
                &format!("expected {expected:?}"),
                actual,
            ))
        }
    }

    fn peek(&mut self) -> Result<Option<&Token>, Status> {
        if self.lookahead.is_none() {
            self.lookahead = self.lexer.next_token()?;
        }
        Ok(self.lookahead.as_ref())
    }

    fn next(&mut self) -> Result<Option<Token>, Status> {
        if self.lookahead.is_some() {
            Ok(self.lookahead.take())
        } else {
            self.lexer.next_token()
        }
    }
}

struct ContractLexer<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> ContractLexer<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, offset: 0 }
    }

    fn next_token(&mut self) -> Result<Option<Token>, Status> {
        self.skip_trivia()?;
        let Some(character) = self.remaining().chars().next() else {
            return Ok(None);
        };
        let token = match character {
            '(' => {
                self.offset += 1;
                Token::LParen
            }
            ')' => {
                self.offset += 1;
                Token::RParen
            }
            ':' => {
                self.offset += 1;
                Token::Colon
            }
            ',' => {
                self.offset += 1;
                Token::Comma
            }
            '"' => Token::Text(self.read_string()?),
            character if character.is_ascii_alphabetic() || character == '_' => {
                Token::Ident(self.read_identifier())
            }
            _ => {
                return Err(Status::invalid_argument(format!(
                    "Invalid token in '{CONTRACT_NAME}' near '{}'",
                    self.remaining().chars().take(16).collect::<String>()
                )));
            }
        };
        Ok(Some(token))
    }

    fn skip_trivia(&mut self) -> Result<(), Status> {
        loop {
            let remaining = self.remaining();
            let whitespace = remaining
                .char_indices()
                .take_while(|(_, character)| character.is_whitespace())
                .map(|(index, character)| index + character.len_utf8())
                .last()
                .unwrap_or(0);
            self.offset += whitespace;
            if self.remaining().starts_with("//") {
                self.offset += self
                    .remaining()
                    .find('\n')
                    .unwrap_or(self.remaining().len());
                continue;
            }
            if self.remaining().starts_with("/*") {
                let Some(end) = self.remaining()[2..].find("*/") else {
                    return Err(Status::invalid_argument(format!(
                        "Unterminated comment in '{CONTRACT_NAME}'"
                    )));
                };
                self.offset += end + 4;
                continue;
            }
            return Ok(());
        }
    }

    fn read_string(&mut self) -> Result<String, Status> {
        let start = self.offset;
        self.offset += 1;
        let mut escaped = false;
        while let Some(character) = self.remaining().chars().next() {
            self.offset += character.len_utf8();
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                let literal = &self.input[start..self.offset];
                return serde_json::from_str(literal).map_err(|error| {
                    Status::invalid_argument(format!(
                        "Invalid string in '{CONTRACT_NAME}': {error}"
                    ))
                });
            }
        }
        Err(Status::invalid_argument(format!(
            "Unterminated string in '{CONTRACT_NAME}'"
        )))
    }

    fn read_identifier(&mut self) -> String {
        let start = self.offset;
        while let Some(character) = self.remaining().chars().next() {
            if !character.is_ascii_alphanumeric() && character != '_' && character != '-' {
                break;
            }
            self.offset += character.len_utf8();
        }
        self.input[start..self.offset].to_string()
    }

    fn remaining(&self) -> &'a str {
        &self.input[self.offset..]
    }
}

fn contract_syntax_error(message: &str, token: Option<Token>) -> Status {
    Status::invalid_argument(format!(
        "Invalid '{CONTRACT_NAME}' declaration: {message}, found {token:?}"
    ))
}

#[cfg(test)]
mod tests {
    use super::{InvoiceTemplateDefinition, ProfileCatalog, table_requests_from_template};
    use std::collections::{HashMap, HashSet};

    fn request(typst_source: &str) -> InvoiceTemplateDefinition {
        InvoiceTemplateDefinition {
            profile_name: "sales".to_string(),
            table_name: "retail_invoice".to_string(),
            typst_source: typst_source.to_string(),
            row_display_columns: Vec::new(),
        }
    }

    fn catalog(entries: &[(&str, &[&str])]) -> ProfileCatalog {
        entries
            .iter()
            .map(|(table, columns)| {
                (
                    (*table).to_string(),
                    columns
                        .iter()
                        .map(|column| (*column).to_string())
                        .collect::<HashSet<_>>(),
                )
            })
            .collect::<HashMap<_, _>>()
    }

    #[test]
    fn infers_single_and_repeated_references_and_defaults_missing_fields_to_text() {
        let result = table_requests_from_template(
            request(
                r#"#let komp_ac_fields = (
                    "sidlo.nazov",
                    "sidlo.mesto",
                    "people[].name",
                    "people[].surname",
                    "people[].requested_quantity",
                )"#,
            ),
            &catalog(&[
                ("sidlo", &["nazov", "mesto"]),
                ("people", &["name", "surname"]),
            ]),
        )
        .expect("valid concise contract");

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].table_name, "retail_invoice");
        // The only column is the link the reference produced.
        assert_eq!(result[0].request.columns.len(), 1);
        assert_eq!(result[0].request.columns[0].name, "sidlo");
        assert_eq!(result[0].request.columns[0].field_type, "link(sidlo)");

        assert_eq!(result[1].table_name, "retail_invoice_people");
        assert_eq!(result[1].collection_path.as_deref(), Some("people[]"));
        // The link to the parent leads, then the reference, then the field that
        // matched nothing and fell back to text.
        assert_eq!(result[1].request.columns.len(), 3);
        assert_eq!(
            result[1].request.columns[0].field_type,
            "link(retail_invoice)"
        );
        assert_eq!(result[1].request.columns[1].field_type, "link(people)");
        assert_eq!(result[1].request.columns[2].name, "requested_quantity");
        assert_eq!(result[1].request.columns[2].field_type, "text");
    }

    #[test]
    fn creates_local_text_columns_when_no_catalog_field_matches() {
        let result = table_requests_from_template(
            request(
                r#"#let komp_ac_fields = (
                "invoice.number",
                "invoice.issued_at",
            )"#,
            ),
            &ProfileCatalog::new(),
        )
        .expect("valid local fields");

        assert_eq!(result[0].request.columns.len(), 2);
        assert_eq!(result[0].request.columns[0].name, "number");
        assert_eq!(result[0].request.columns[1].name, "issued_at");
        assert!(
            result[0]
                .request
                .columns
                .iter()
                .all(|column| column.field_type == "text")
        );
    }

    #[test]
    fn creates_one_child_table_for_each_sibling_array() {
        let result = table_requests_from_template(
            request(
                r#"#let komp_ac_fields = (
                    "number",
                    "items[].quantity",
                    "payments[].amount",
                )"#,
            ),
            &ProfileCatalog::new(),
        )
        .expect("valid contract");

        assert_eq!(result.len(), 3);
        assert_eq!(result[1].table_name, "retail_invoice_items");
        assert_eq!(result[2].table_name, "retail_invoice_payments");
        assert_eq!(
            result[1].parent_table_name.as_deref(),
            Some("retail_invoice")
        );
        assert_eq!(
            result[2].parent_table_name.as_deref(),
            Some("retail_invoice")
        );
    }

    #[test]
    fn nested_array_references_its_immediate_parent_table() {
        let result = table_requests_from_template(
            request(
                r#"#let komp_ac_fields = (
                    "number",
                    "packages[].label",
                    "packages[].items[].quantity",
                )"#,
            ),
            &ProfileCatalog::new(),
        )
        .expect("valid contract");

        assert_eq!(result.len(), 3);
        assert_eq!(result[1].table_name, "retail_invoice_packages");
        assert_eq!(result[2].table_name, "retail_invoice_packages_items");
        assert_eq!(
            result[2].parent_table_name.as_deref(),
            Some("retail_invoice_packages")
        );
        assert_eq!(
            result[2].request.columns[0].field_type,
            "link(retail_invoice_packages)"
        );
    }

    #[test]
    fn rejects_missing_contract() {
        let error =
            table_requests_from_template(request("#let title = [Invoice]"), &ProfileCatalog::new())
                .expect_err("missing contract");
        assert!(error.message().contains("has no '#let komp_ac_fields"));
    }

    #[test]
    fn bundled_invoice_example_creates_root_and_nested_collection_tables() {
        let result = table_requests_from_template(
            request(include_str!("../../../examples/invoice_table_bundle.typ")),
            &catalog(&[("customer", &["name"]), ("products", &["name"])]),
        )
        .expect("valid bundled invoice contract");

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].table_name, "retail_invoice");
        assert!(
            result[0]
                .request
                .columns
                .iter()
                .any(|column| column.field_type == "link(customer)")
        );

        assert_eq!(result[1].table_name, "retail_invoice_products");
        assert_eq!(result[1].collection_path.as_deref(), Some("products[]"));
        assert_eq!(
            result[1].parent_table_name.as_deref(),
            Some("retail_invoice")
        );
        assert_eq!(
            result[1].request.columns[0].field_type,
            "link(retail_invoice)"
        );
        assert_eq!(result[1].request.columns[1].field_type, "link(products)");
        assert_eq!(result[2].table_name, "retail_invoice_products_allocations");
        assert_eq!(
            result[2].collection_path.as_deref(),
            Some("products[].allocations[]")
        );
        assert_eq!(
            result[2].parent_table_name.as_deref(),
            Some("retail_invoice_products")
        );
        assert_eq!(
            result[2].request.columns[0].field_type,
            "link(retail_invoice_products)"
        );
    }
}
