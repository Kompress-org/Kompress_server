use crate::db::DatabaseContext;
use crate::accounting::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::komp_ac::table_definition::{
    ApplyInvoiceTemplateTableRequest, CreateInvoiceTemplateTableRequest,
    CreateInvoiceTemplateTableResponse, GeneratedInvoiceTemplateTable,
    InvoiceTemplateAccountingRole, InvoiceTemplateFieldBinding,
    InvoiceTemplateTableDefinition, PostTableDefinitionRequest,
};
use std::collections::{HashMap, HashSet};
use tonic::Status;

use super::post_table_definition::{execute_table_definition, prepare_table_definition};

pub async fn create_invoice_template_table(
    _db_pool: &DatabaseContext,
    _request: CreateInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    Err(Status::failed_precondition(
        "Use ApplyInvoiceTemplateTable with administrator-approved typed tables and field bindings",
    ))
}

pub async fn apply_invoice_template_table(
    db_pool: &DatabaseContext,
    request: ApplyInvoiceTemplateTableRequest,
) -> Result<CreateInvoiceTemplateTableResponse, Status> {
    let selected_template_name = request.template_name.trim();
    if selected_template_name.is_empty() {
        return Err(Status::invalid_argument("Template name is required"));
    }
    if request.template_version_id <= 0 {
        return Err(Status::invalid_argument(
            "A positive Typst template version ID is required",
        ));
    }
    let schema_change = crate::catalog::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|error| crate::error::internal(format!("Failed to start transaction: {error}")))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(lower(btrim($1)), 0))")
        .bind(selected_template_name)
        .execute(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to lock Typst template: {error}")))?;
    let template = load_global_template(
        &mut tx,
        selected_template_name,
        request.template_version_id,
    )
    .await?;
    if canonical_table_name(&template.input_table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
        return Err(Status::failed_precondition(
            "custom_exchange_rates must be created with CreateCustomExchangeRatesTable",
        ));
    }
    let profile_name = request.profile_name.trim().to_string();
    let root_table_name = template.input_table_name.clone();
    let contract = parse_contract(&template.source_code)?;
    let approved = validate_admin_bundle(
        &profile_name,
        &template.input_table_name,
        &contract,
        request.tables,
        request.field_bindings,
    )?;
    let mut prepared = approved
        .tables
        .into_iter()
        .map(|table| {
            let definition = prepare_table_definition(table.definition)?;
            Ok((table.collection_path, table.parent_collection_path, table.table_name, definition))
        })
        .collect::<Result<Vec<_>, Status>>()?;
    prepared.sort_by_key(|(scope, _, _, _)| scope_depth(scope));

    let mut tables = Vec::with_capacity(prepared.len());
    let mut table_names_by_scope = HashMap::new();
    for (collection_path, parent_collection_path, table_name, definition) in prepared {
        let parent_table_name = collection_path
            .as_ref()
            .and_then(|_| table_names_by_scope.get(&parent_collection_path))
            .cloned();
        let result = match execute_table_definition(&mut tx, definition).await {
            Ok(result) => result,
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error);
            }
        };
        table_names_by_scope.insert(collection_path.clone(), table_name.clone());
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
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(&profile_name)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to resolve profile: {error}")))?;

    persist_approved_bindings(
        &mut tx,
        schema_id,
        template.version_id,
        &profile_name,
        &table_names_by_scope,
        &approved.bindings,
    )
    .await?;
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

    schema_change.commit(tx)
        .await
        .map_err(|error| crate::error::internal(format!("Failed to commit transaction: {error}")))?;
    Ok(CreateInvoiceTemplateTableResponse {
        success: true,
        tables,
        template_version_id: template.version_id,
    })
}

#[derive(Debug)]
struct ApprovedBundle {
    tables: Vec<ApprovedTable>,
    bindings: Vec<ApprovedBinding>,
}

#[derive(Debug)]
struct ApprovedTable {
    collection_path: Option<String>,
    parent_collection_path: Option<String>,
    table_name: String,
    definition: PostTableDefinitionRequest,
}

#[derive(Debug)]
struct ApprovedBinding {
    field_path: String,
    collection_path: Option<String>,
    column_name: Option<String>,
    accounting_role: Option<&'static str>,
    source_table_name: Option<String>,
    source_column_name: Option<String>,
    ordinal: i32,
}

fn validate_admin_bundle(
    profile_name: &str,
    input_table_name: &str,
    contract: &[String],
    tables: Vec<InvoiceTemplateTableDefinition>,
    bindings: Vec<InvoiceTemplateFieldBinding>,
) -> Result<ApprovedBundle, Status> {
    if profile_name.is_empty() {
        return Err(Status::invalid_argument("Profile name is required"));
    }
    let scopes = group_fields_by_scope(contract.to_vec())?;
    let expected_scopes = scopes
        .iter()
        .map(|scope| scope.collection_path.clone())
        .collect::<HashSet<_>>();
    let parent_by_scope = scopes
        .into_iter()
        .map(|scope| (scope.collection_path, scope.parent_collection_path))
        .collect::<HashMap<_, _>>();
    let mut approved_tables = Vec::with_capacity(tables.len());
    let mut definitions_by_scope = HashMap::new();
    for table in tables {
        let collection_path = normalize_collection_path(&table.collection_path)?;
        if !expected_scopes.contains(&collection_path) {
            return Err(Status::invalid_argument(format!(
                "Table scope '{}' is not declared by komp_ac_fields",
                table.collection_path
            )));
        }
        let definition = table.definition.ok_or_else(|| {
            Status::invalid_argument(format!(
                "Table scope '{}' has no table definition",
                table.collection_path
            ))
        })?;
        if definition.profile_name != profile_name {
            return Err(Status::invalid_argument(format!(
                "Table '{}' belongs to profile '{}', not '{}'",
                definition.table_name, definition.profile_name, profile_name
            )));
        }
        if definition.global {
            return Err(Status::invalid_argument(
                "Invoice template tables cannot be global",
            ));
        }
        if collection_path.is_none()
            && canonical_table_name(&definition.table_name)
                != canonical_table_name(input_table_name)
        {
            return Err(Status::invalid_argument(format!(
                "The root table must be named '{input_table_name}'"
            )));
        }
        if canonical_table_name(&definition.table_name) == CUSTOM_EXCHANGE_RATES_TABLE_NAME {
            return Err(Status::failed_precondition(
                "custom_exchange_rates must be created with CreateCustomExchangeRatesTable",
            ));
        }
        if definitions_by_scope
            .insert(collection_path.clone(), definition.clone())
            .is_some()
        {
            return Err(Status::invalid_argument(format!(
                "Table scope '{}' was submitted more than once",
                table.collection_path
            )));
        }
        approved_tables.push(ApprovedTable {
            parent_collection_path: parent_by_scope
                .get(&collection_path)
                .cloned()
                .flatten(),
            table_name: definition.table_name.clone(),
            collection_path,
            definition,
        });
    }
    if definitions_by_scope.keys().cloned().collect::<HashSet<_>>() != expected_scopes {
        return Err(Status::invalid_argument(
            "Exactly one table definition is required for the root and every [] scope",
        ));
    }
    let mut table_names = HashSet::new();
    for table in &approved_tables {
        if !table_names.insert(canonical_table_name(&table.table_name)) {
            return Err(Status::invalid_argument(format!(
                "Table '{}' is used by more than one template scope",
                table.table_name
            )));
        }
        if table.collection_path.is_some() {
            let parent = definitions_by_scope
                .get(&table.parent_collection_path)
                .ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "Parent scope '{}' is missing",
                        table.parent_collection_path.as_deref().unwrap_or("root")
                    ))
                })?;
            let expected_link = format!("link({})", parent.table_name);
            if !table.definition.columns.iter().any(|column| {
                column.field_type.eq_ignore_ascii_case(&expected_link) && column.required
            }) {
                return Err(Status::invalid_argument(format!(
                    "Table '{}' must contain a required link to parent table '{}'",
                    table.table_name, parent.table_name
                )));
            }
        }
    }

    let contract_set = contract.iter().cloned().collect::<HashSet<_>>();
    let mut submitted_paths = HashSet::new();
    let mut approved_bindings = Vec::with_capacity(bindings.len());
    for (ordinal, binding) in bindings.into_iter().enumerate() {
        if !contract_set.contains(&binding.field_path) {
            return Err(Status::invalid_argument(format!(
                "Field binding '{}' is not declared by komp_ac_fields",
                binding.field_path
            )));
        }
        if !submitted_paths.insert(binding.field_path.clone()) {
            return Err(Status::invalid_argument(format!(
                "Field '{}' was bound more than once",
                binding.field_path
            )));
        }
        let collection_path = normalize_collection_path(&binding.collection_path)?;
        let expected_scope = collection_paths(&binding.field_path)?.last().cloned();
        if collection_path != expected_scope {
            return Err(Status::invalid_argument(format!(
                "Field '{}' belongs to scope '{}', not '{}'",
                binding.field_path,
                expected_scope.as_deref().unwrap_or("root"),
                binding.collection_path
            )));
        }
        let definition = definitions_by_scope.get(&collection_path).expect("validated scope");
        let role = InvoiceTemplateAccountingRole::try_from(binding.accounting_role)
            .map_err(|_| Status::invalid_argument("Unknown accounting role"))?;
        let accounting_role = accounting_role_name(role);
        let column_name = binding.column_name.trim();
        let source_table_name = binding.source_table_name.trim();
        let source_column_name = binding.source_column_name.trim();
        if source_table_name.is_empty() != source_column_name.is_empty() {
            return Err(Status::invalid_argument(format!(
                "Field '{}' must name both its source table and source column",
                binding.field_path
            )));
        }
        match accounting_role {
            Some(_) => {
                if !column_name.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "Accounting binding '{}' cannot also name a regular column",
                        binding.field_path
                    )));
                }
                if !source_table_name.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "Accounting binding '{}' cannot use a linked source",
                        binding.field_path
                    )));
                }
                if !definition
                    .columns
                    .iter()
                    .any(|column| column.field_type.eq_ignore_ascii_case("accounting"))
                {
                    return Err(Status::invalid_argument(format!(
                        "Table '{}' does not define an ACCOUNTING column",
                        definition.table_name
                    )));
                }
            }
            None => {
                if column_name.is_empty() {
                    return Err(Status::invalid_argument(format!(
                        "Field '{}' must name a column or accounting role",
                        binding.field_path
                    )));
                }
                if !definition.columns.iter().any(|column| {
                    !column.field_type.eq_ignore_ascii_case("accounting")
                        && canonical_alias(&column.name) == canonical_alias(column_name)
                }) {
                    return Err(Status::invalid_argument(format!(
                        "Column '{}' is not declared by table '{}'",
                        column_name, definition.table_name
                    )));
                }
                if !source_table_name.is_empty() {
                    let expected_link = format!("link({source_table_name})");
                    let source_link = definition.columns.iter().find(|column| {
                        canonical_alias(&column.name) == canonical_alias(column_name)
                    });
                    if !source_link.is_some_and(|column| column.field_type.eq_ignore_ascii_case(&expected_link)) {
                        return Err(Status::invalid_argument(format!(
                            "Field '{}' source must use a LINK column to '{}'",
                            binding.field_path, source_table_name
                        )));
                    }
                }
            }
        }
        approved_bindings.push(ApprovedBinding {
            field_path: binding.field_path,
            collection_path,
            column_name: accounting_role.is_none().then(|| column_name.to_string()),
            accounting_role,
            source_table_name: (!source_table_name.is_empty()).then(|| source_table_name.to_string()),
            source_column_name: (!source_column_name.is_empty()).then(|| source_column_name.to_string()),
            ordinal: i32::try_from(ordinal)
                .map_err(|_| Status::invalid_argument("Too many field bindings"))?,
        });
    }
    if submitted_paths != contract_set {
        let mut missing = contract_set
            .difference(&submitted_paths)
            .cloned()
            .collect::<Vec<_>>();
        missing.sort();
        return Err(Status::invalid_argument(format!(
            "Every komp_ac_fields path must be bound; missing: {}",
            missing.join(", ")
        )));
    }
    Ok(ApprovedBundle {
        tables: approved_tables,
        bindings: approved_bindings,
    })
}

fn normalize_collection_path(path: &str) -> Result<Option<String>, Status> {
    let path = path.trim();
    if path.is_empty() {
        return Ok(None);
    }
    if !path.ends_with("[]") || collection_paths(path)?.last().map(String::as_str) != Some(path) {
        return Err(Status::invalid_argument(format!(
            "Collection scope '{path}' must be a valid path ending in []"
        )));
    }
    Ok(Some(path.to_string()))
}

fn scope_depth(scope: &Option<String>) -> usize {
    scope.as_deref().map_or(0, |scope| scope.matches("[]").count())
}

fn accounting_role_name(role: InvoiceTemplateAccountingRole) -> Option<&'static str> {
    match role {
        InvoiceTemplateAccountingRole::Unspecified => None,
        InvoiceTemplateAccountingRole::InvoiceTemplateAccountingName => Some("name"),
        InvoiceTemplateAccountingRole::InvoiceTemplateAccountingTaxPointDate => {
            Some("tax_point_date")
        }
        InvoiceTemplateAccountingRole::InvoiceTemplateAccountingAccount => Some("account"),
        InvoiceTemplateAccountingRole::InvoiceTemplateAccountingDebit => Some("debit"),
        InvoiceTemplateAccountingRole::InvoiceTemplateAccountingCredit => Some("credit"),
    }
}

async fn persist_approved_bindings(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema_id: i64,
    template_version_id: i64,
    profile_name: &str,
    table_names_by_scope: &HashMap<Option<String>, String>,
    bindings: &[ApprovedBinding],
) -> Result<(), Status> {
    for binding in bindings {
        let table_name = table_names_by_scope
            .get(&binding.collection_path)
            .ok_or_else(|| crate::error::internal("Validated template table scope is missing"))?;
        let table_definition_id = sqlx::query_scalar::<_, i64>(
            r#"SELECT definition.id
               FROM table_definitions definition
               JOIN schemas profile ON profile.id = definition.schema_id
               WHERE profile.name = $1
                 AND definition.canonical_table_name = lower($2)
                 AND definition.deleted = FALSE"#,
        )
        .bind(profile_name)
        .bind(canonical_table_name(table_name))
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to resolve template table '{table_name}': {error}"
            ))
        })?;
        let (column_definition_id, accounting_role) = if let Some(role) = binding.accounting_role {
            let accounting = sqlx::query_as::<_, (String, String, String, String, String)>(
                r#"SELECT name_physical_column, tax_point_date_physical_column,
                          account_physical_column, debit_physical_column, credit_physical_column
                   FROM table_accounting_definitions
                   WHERE table_definition_id = $1"#,
            )
            .bind(table_definition_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to resolve ACCOUNTING columns for '{table_name}': {error}"
                ))
            })?
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Validated ACCOUNTING definition for '{table_name}' was not created"
                ))
            })?;
            let physical_name = match role {
                "name" => accounting.0,
                "tax_point_date" => accounting.1,
                "account" => accounting.2,
                "debit" => accounting.3,
                "credit" => accounting.4,
                _ => return Err(crate::error::internal("Unknown validated accounting role")),
            };
            let column_id = sqlx::query_scalar::<_, i64>(
                r#"SELECT id FROM table_definition_columns
                   WHERE table_definition_id = $1 AND physical_name = $2"#,
            )
            .bind(table_definition_id)
            .bind(physical_name)
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to resolve ACCOUNTING role '{role}' for '{table_name}': {error}"
                ))
            })?;
            (column_id, Some(role))
        } else {
            let column_name = binding
                .column_name
                .as_deref()
                .ok_or_else(|| crate::error::internal("Validated column binding is missing"))?;
            let column_id = sqlx::query_scalar::<_, i64>(
                r#"SELECT id FROM table_definition_columns
                   WHERE table_definition_id = $1 AND canonical_display_name = $2"#,
            )
            .bind(table_definition_id)
            .bind(canonical_alias(column_name))
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!(
                    "Failed to resolve column '{column_name}' for '{table_name}': {error}"
                ))
            })?;
            (column_id, None)
        };
        sqlx::query(
            r#"UPDATE table_definition_columns
               SET invoice_template_managed = TRUE
               WHERE id = $1"#,
        )
        .bind(column_definition_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to mark template column: {error}"))
        })?;
        let source = match (&binding.source_table_name, &binding.source_column_name) {
            (Some(source_table_name), Some(source_column_name)) => {
                let source = sqlx::query_as::<_, (i64, i64)>(
                    r#"SELECT source_table.id, source_column.id
                       FROM table_definitions source_table
                       JOIN schemas profile ON profile.id = source_table.schema_id
                       JOIN table_definition_columns source_column
                         ON source_column.table_definition_id = source_table.id
                       WHERE profile.name = $1
                         AND source_table.canonical_table_name = lower($2)
                         AND source_table.deleted = FALSE
                         AND source_column.canonical_display_name = $3"#,
                )
                .bind(profile_name)
                .bind(canonical_table_name(source_table_name))
                .bind(canonical_alias(source_column_name))
                .fetch_optional(&mut **tx)
                .await
                .map_err(|error| crate::error::internal(format!("Failed to resolve source field '{}.{}': {error}", source_table_name, source_column_name)))?
                .ok_or_else(|| Status::invalid_argument(format!("Source field '{}.{}' was not found", source_table_name, source_column_name)))?;
                (Some(source.0), Some(source.1))
            }
            (None, None) => (None, None),
            _ => return Err(crate::error::internal("Validated source mapping is incomplete")),
        };
        sqlx::query(
            r#"INSERT INTO invoice_template_field_bindings
                   (schema_id, template_version_id, field_path, ordinal,
                    table_definition_id, column_definition_id, accounting_role,
                    source_table_definition_id, source_column_definition_id)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"#,
        )
        .bind(schema_id)
        .bind(template_version_id)
        .bind(&binding.field_path)
        .bind(binding.ordinal)
        .bind(table_definition_id)
        .bind(column_definition_id)
        .bind(accounting_role)
        .bind(source.0)
        .bind(source.1)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to persist binding for '{}': {error}",
                binding.field_path
            ))
        })?;
    }
    Ok(())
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
    template_version_id: i64,
) -> Result<GlobalTemplateVersion, Status> {
    sqlx::query_as::<_, (i64, i64, String, String, String)>(
        r#"SELECT template.id, version_row.id, template.template_name,
                  template.input_table_name, version_row.source_code
           FROM typst_templates template
           JOIN typst_template_versions version_row
             ON version_row.template_id = template.id
           WHERE template.canonical_template_name = lower(btrim($1))
             AND version_row.id = $2"#,
    )
    .bind(template_name)
    .bind(template_version_id)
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
    .ok_or_else(|| {
        Status::not_found(format!(
            "Typst template '{template_name}' version {template_version_id} was not found"
        ))
    })
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_identifier(schema), quote_identifier(table))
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
struct TableScope {
    collection_path: Option<String>,
    parent_collection_path: Option<String>,
    fields: Vec<String>,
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
    common::typst_contract::collection_paths(path)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

pub(crate) fn parse_contract(source: &str) -> Result<Vec<String>, Status> {
    common::typst_contract::parse(source)
        .map(|contract| contract.field_paths)
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::validate_admin_bundle;
    use common::proto::komp_ac::table_definition::{
        ColumnDefinition, GeneratedColumnAlias, InvoiceTemplateAccountingRole,
        InvoiceTemplateFieldBinding, InvoiceTemplateTableDefinition, MoneyRounding,
        PostTableDefinitionRequest,
    };
    fn column(name: &str, field_type: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: name.to_string(),
            field_type: field_type.to_string(),
            rounding: MoneyRounding::None.into(),
            quantity_ledger: false,
            currency: if field_type.eq_ignore_ascii_case("accounting") {
                "EUR".to_string()
            } else {
                String::new()
            },
            required: false,
            boolean_ledger: 0,
            linked_value: None,
        }
    }

    fn table(
        scope: &str,
        table_name: &str,
        columns: Vec<ColumnDefinition>,
    ) -> InvoiceTemplateTableDefinition {
        let generated_aliases = columns
            .iter()
            .any(|column| column.field_type.eq_ignore_ascii_case("accounting"))
            .then(|| GeneratedColumnAlias {
                generated_name: "debit".to_string(),
                alias: "Má dať".to_string(),
            })
            .into_iter()
            .collect();
        InvoiceTemplateTableDefinition {
            collection_path: scope.to_string(),
            definition: Some(PostTableDefinitionRequest {
                profile_name: "sales".to_string(),
                table_name: table_name.to_string(),
                columns,
                indexes: Vec::new(),
                accounting_currency: "EUR".to_string(),
                rate_source_id: "ecb".to_string(),
                foreign_currencies: Vec::new(),
                global: false,
                row_display_columns: Vec::new(),
                generated_aliases,
            }),
        }
    }

    fn regular(path: &str, scope: &str, column: &str) -> InvoiceTemplateFieldBinding {
        InvoiceTemplateFieldBinding {
            field_path: path.to_string(),
            collection_path: scope.to_string(),
            column_name: column.to_string(),
            accounting_role: InvoiceTemplateAccountingRole::Unspecified.into(),
            source_table_name: String::new(),
            source_column_name: String::new(),
        }
    }

    fn accounting(
        path: &str,
        role: InvoiceTemplateAccountingRole,
    ) -> InvoiceTemplateFieldBinding {
        InvoiceTemplateFieldBinding {
            field_path: path.to_string(),
            collection_path: String::new(),
            column_name: String::new(),
            accounting_role: role.into(),
            source_table_name: String::new(),
            source_column_name: String::new(),
        }
    }

    #[test]
    fn admin_types_and_shuffled_accounting_roles_are_accepted_without_positional_matching() {
        let contract = vec![
            "footer.credit".to_string(),
            "header.number".to_string(),
            "posting.account".to_string(),
            "description".to_string(),
            "dates.tax_point".to_string(),
            "summary.debit".to_string(),
        ];
        let result = validate_admin_bundle(
            "sales",
            "invoice",
            &contract,
            vec![table(
                "",
                "invoice",
                vec![column("invoice_number", "bigint"), column("accounting", "accounting")],
            )],
            vec![
                accounting(
                    "posting.account",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingAccount,
                ),
                accounting(
                    "footer.credit",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingCredit,
                ),
                regular("header.number", "", "invoice_number"),
                accounting(
                    "summary.debit",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingDebit,
                ),
                accounting(
                    "description",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingName,
                ),
                accounting(
                    "dates.tax_point",
                    InvoiceTemplateAccountingRole::InvoiceTemplateAccountingTaxPointDate,
                ),
            ],
        )
        .unwrap();

        assert_eq!(result.bindings.len(), contract.len());
        assert_eq!(result.tables[0].definition.columns[0].field_type, "bigint");
        assert_eq!(result.bindings[0].accounting_role, Some("account"));
        assert_eq!(result.bindings[1].accounting_role, Some("credit"));
        assert_eq!(result.bindings[2].column_name.as_deref(), Some("invoice_number"));
    }

    #[test]
    fn every_typst_path_must_be_bound_exactly_once() {
        let error = validate_admin_bundle(
            "sales",
            "invoice",
            &["number".to_string(), "issued_at".to_string()],
            vec![table("", "invoice", vec![column("number", "text")])],
            vec![regular("number", "", "number")],
        )
        .unwrap_err();

        assert!(error.message().contains("missing: issued_at"));
    }

    #[test]
    fn linked_source_fields_require_and_preserve_the_declared_link_target() {
        let mut binding = regular("customer.name", "", "customer");
        binding.source_table_name = "customers".to_string();
        binding.source_column_name = "name".to_string();
        let result = validate_admin_bundle(
            "sales",
            "invoice",
            &["customer.name".to_string()],
            vec![table("", "invoice", vec![column("customer", "link(customers)")])],
            vec![binding],
        )
        .unwrap();

        assert_eq!(result.bindings[0].column_name.as_deref(), Some("customer"));
        assert_eq!(result.bindings[0].source_table_name.as_deref(), Some("customers"));
        assert_eq!(result.bindings[0].source_column_name.as_deref(), Some("name"));
    }

    #[test]
    fn repeated_scope_requires_its_own_table_and_parent_link() {
        let error = validate_admin_bundle(
            "sales",
            "invoice",
            &["number".to_string(), "items[].quantity".to_string()],
            vec![
                table("", "invoice", vec![column("number", "text")]),
                table("items[]", "invoice_items", vec![column("quantity", "int")]),
            ],
            vec![
                regular("number", "", "number"),
                regular("items[].quantity", "items[]", "quantity"),
            ],
        )
        .unwrap_err();

        assert!(error.message().contains("required link to parent table 'invoice'"));
    }

}
