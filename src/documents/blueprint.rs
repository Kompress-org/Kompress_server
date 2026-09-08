use super::{DocumentFormat, format::AccountingBindingRole, provisioning, repo};
use crate::capabilities::contracts::{
    BlueprintAction as ActionRecord, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintPlanContext, BlueprintSettings, BlueprintTableIds,
    ProfileBlueprint, TableContract,
};
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, validate_table_identifier,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub(crate) struct DocumentBlueprint(pub DocumentFormat);

impl DocumentBlueprint {
    fn decode(&self, settings: &BlueprintSettings) -> Result<DocumentContract, Status> {
        let value = settings
            .get(self.0.module_id())
            .ok_or_else(|| Status::invalid_argument("Document blueprint settings are missing"))?;
        serde_json::from_value(value.clone()).map_err(|error| {
            Status::invalid_argument(format!("Invalid document blueprint: {error}"))
        })
    }
}

impl ProfileBlueprint for DocumentBlueprint {
    fn fields(&self) -> &'static [&'static str] {
        match self.0 {
            DocumentFormat::Typst => &["documents_typst"],
            DocumentFormat::PlainText => &["documents_text"],
        }
    }

    fn template_count(&self, settings: &BlueprintSettings) -> Result<usize, Status> {
        Ok(self.decode(settings)?.templates.len())
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        let contract = self.decode(settings)?;
        for template in &contract.templates {
            self.0.fields(&template.source_code)?;
            self.0.validate_renderer(&template.renderer_version)?;
            if digest(template.source_code.as_bytes()) != template.source_sha256 {
                return Err(Status::invalid_argument(
                    "Document template source checksum does not match",
                ));
            }
        }
        Ok(())
    }

    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableContract],
    ) -> Result<(), Status> {
        validate_contract(&self.decode(settings)?, tables, self.0)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let profile: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
            .bind(schema_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to resolve exported document profile"))?;
        self.0.require_on(&mut **tx, &profile).await?;
        let (templates, enabled_templates, invoice_bindings) = load_template_contracts(
            tx,
            &profile,
            schema_id,
            &table_ids.iter().copied().collect(),
            self.0,
        )
        .await?;
        let value = serde_json::to_value(DocumentContract {
            templates,
            enabled_templates,
            invoice_bindings,
        })
        .map_err(|error| crate::error::internal(error.to_string()))?;
        Ok(BlueprintSettings::from([(
            self.0.module_id().into(),
            value,
        )]))
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(Vec::new());
        }
        let profile: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
            .bind(schema_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to resolve document dependencies"))?;
        let bindings = provisioning::qualified(&profile, "document_template_bindings");
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT DISTINCT binding.source_table_definition_id, 'document template binding'::text FROM {bindings} binding JOIN table_definitions definition ON definition.id = binding.table_definition_id WHERE definition.schema_id = $1 AND definition.canonical_table_name = $2 AND binding.source_table_definition_id IS NOT NULL",
        ))).bind(schema_id).bind(common::alias::canonical_table_name(&table.name))
            .fetch_all(&mut **tx).await.map_err(internal("Failed to load document dependencies"))
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<ActionRecord>, Status> {
        let contract = self.decode(settings)?;
        validate_contract(&contract, context.tables, self.0)?;
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('document_templates') IS NOT NULL")
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("Failed to inspect document storage"))?;
        let mut actions = Vec::new();
        if installed {
            plan_templates(tx, &contract, &mut actions, self.0).await?;
        } else {
            for template in &contract.templates {
                actions.push(action(
                    "create",
                    format!("template/{}", template.name),
                    "template and tested source version are missing",
                ));
            }
        }
        if let Some(id) = context.target_schema_id {
            plan_enabled_templates(tx, id, context.target_profile_name, &contract, &mut actions)
                .await?;
        }
        Ok(actions)
    }

    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<BlueprintApplyResult, Status> {
        let contract = self.decode(settings)?;
        if phase == BlueprintImportPhase::BeforeTables {
            crate::capabilities::runtime::configuration::activate_module(
                tx,
                crate::capabilities::contracts::ModuleContext {
                    schema_id: context.target_schema_id,
                    profile_name: context.target_profile_name,
                    global: false,
                },
                self.0.module_id(),
            )
            .await?;
            let rows = sqlx::query_as::<_, (String, i64)>(
                "SELECT definition.table_name, definition.id FROM table_definitions definition
                 JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
                 WHERE definition.schema_id = $1 AND binding.owner_module = $2 AND definition.deleted = FALSE",
            ).bind(context.target_schema_id).bind(self.0.module_id()).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            return Ok(BlueprintApplyResult {
                table_ids: rows.into_iter().map(|(name, id)| ((false, name), id)).collect(), ..Default::default()
            });
        }
        if phase != BlueprintImportPhase::AfterTables {
            return Ok(BlueprintApplyResult::default());
        }
        self.0
            .require_on(&mut **tx, context.target_profile_name)
            .await?;
        let (template_ids, templates_created, templates_reused) =
            apply_templates(tx, &contract.templates, self.0).await?;
        apply_enabled_templates(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            &contract,
            context.table_ids,
            &template_ids,
        )
        .await?;
        apply_invoice_bindings(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            &contract,
            context.table_ids,
            &template_ids,
        )
        .await?;
        super::tables::reindex_configuration(tx, context.target_profile_name).await?;
        let create_ids = context
            .tables
            .iter()
            .filter(|table| !table.global && table.create)
            .map(|table| context.table_id(table))
            .collect::<Result<HashSet<_>, _>>()?;
        let (templates, enabled_templates, invoice_bindings) = load_template_contracts(
            tx,
            context.target_profile_name,
            context.target_schema_id,
            &create_ids,
            self.0,
        )
        .await?;
        let mut actual = DocumentContract {
            templates,
            enabled_templates,
            invoice_bindings,
        };
        let mut expected = contract;
        normalize_contract(&mut actual);
        normalize_contract(&mut expected);
        if actual != expected {
            return Err(Status::failed_precondition(
                "Imported document templates or bindings failed final contract verification",
            ));
        }
        Ok(BlueprintApplyResult {
            templates_created,
            templates_reused,
            ..Default::default()
        })
    }
}

fn normalize_contract(contract: &mut DocumentContract) {
    contract
        .templates
        .sort_by(|a, b| (&a.name, &a.source_sha256).cmp(&(&b.name, &b.source_sha256)));
    contract
        .enabled_templates
        .sort_by(|a, b| (&a.template_name, &a.root_table).cmp(&(&b.template_name, &b.root_table)));
    contract
        .invoice_bindings
        .sort_by(|a, b| (&a.template_name, &a.field_path).cmp(&(&b.template_name, &b.field_path)));
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct DocumentContract {
    templates: Vec<TemplateContract>,
    enabled_templates: Vec<EnabledTemplateContract>,
    invoice_bindings: Vec<InvoiceBindingContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct TemplateContract {
    name: String,
    input_table_name: String,
    source_code: String,
    source_sha256: String,
    renderer_version: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct EnabledTemplateContract {
    template_name: String,
    template_source_sha256: String,
    root_table: String,
    input_table_name: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct InvoiceBindingContract {
    template_name: String,
    template_source_sha256: String,
    field_path: String,
    ordinal: i32,
    table: String,
    column: String,
    source_table: Option<String>,
    source_column: Option<String>,
    source_global: bool,
    accounting_role: Option<AccountingBindingRole>,
}

fn validate_contract(
    blueprint: &DocumentContract,
    tables: &[TableContract],
    format: DocumentFormat,
) -> Result<(), Status> {
    let mut template_versions = HashSet::new();
    let mut template_fields = HashMap::new();
    for template in &blueprint.templates {
        if template.name.trim().is_empty()
            || template.name.len() > 512
            || template.name != template.name.trim()
        {
            return Err(Status::invalid_argument(
                "Blueprint template name is empty or has surrounding whitespace",
            ));
        }
        validate_table_identifier(
            &template.input_table_name,
            TableIdentifierKind::Reference {
                label: "Blueprint template input table",
            },
        )?;
        if digest(template.source_code.as_bytes()) != template.source_sha256 {
            return Err(Status::invalid_argument(format!(
                "Document template '{}' has an invalid source checksum",
                template.name
            )));
        }
        if template.source_code.is_empty() || template.source_code.len() > 1024 * 1024 {
            return Err(Status::invalid_argument(
                "Template source must contain between 1 byte and 1 MiB",
            ));
        }
        let fields = format.fields(&template.source_code)?;
        format.validate_renderer(&template.renderer_version)?;
        if !template_versions.insert((
            common::alias::canonical_table_name(&template.name),
            template.source_sha256.clone(),
        )) {
            return Err(Status::invalid_argument(format!(
                "Blueprint contains duplicate template version '{}'",
                template.name
            )));
        }
        template_fields.insert(
            (
                common::alias::canonical_table_name(&template.name),
                template.source_sha256.clone(),
            ),
            fields.into_iter().collect::<HashSet<_>>(),
        );
    }
    let mut binding_paths = HashSet::new();
    let mut binding_ordinals = HashSet::new();
    for binding in &blueprint.invoice_bindings {
        validate_table_identifier(
            &binding.table,
            TableIdentifierKind::Reference {
                label: "Blueprint binding table",
            },
        )?;
        validate_physical_identifier(&binding.column, "Blueprint binding column")?;
        if binding.ordinal < 0
            || (binding.source_global && binding.source_table.is_none())
            || binding.source_table.is_some() != binding.source_column.is_some()
        {
            return Err(Status::invalid_argument(format!(
                "Blueprint binding '{}' has an incomplete linked source",
                binding.field_path
            )));
        }
        let template_key = (
            common::alias::canonical_table_name(&binding.template_name),
            binding.template_source_sha256.clone(),
        );
        if !template_fields
            .get(&template_key)
            .is_some_and(|fields| fields.contains(&binding.field_path))
        {
            return Err(Status::invalid_argument(format!(
                "Blueprint binding '{}' is not declared by its Document template",
                binding.field_path
            )));
        }
        if !binding_paths.insert((template_key.clone(), binding.field_path.clone()))
            || !binding_ordinals.insert((template_key.clone(), binding.ordinal))
        {
            return Err(Status::invalid_argument(format!(
                "Blueprint contains duplicate invoice binding '{}'",
                binding.field_path
            )));
        }
        let table = tables
            .iter()
            .find(|table| {
                !table.global
                    && common::alias::canonical_table_name(&table.name)
                        == common::alias::canonical_table_name(&binding.table)
            })
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "Blueprint binding '{}' has missing table '{}'",
                    binding.field_path, binding.table
                ))
            })?;
        if !table
            .columns
            .iter()
            .any(|column| column.physical_name == binding.column)
        {
            return Err(Status::invalid_argument(format!(
                "Blueprint binding '{}' has missing column '{}.{}'",
                binding.field_path, binding.table, binding.column
            )));
        }
        if let (Some(source_table), Some(source_column)) =
            (&binding.source_table, &binding.source_column)
        {
            validate_table_identifier(
                source_table,
                TableIdentifierKind::Reference {
                    label: "Blueprint binding source table",
                },
            )?;
            validate_physical_identifier(source_column, "Blueprint binding source column")?;
            let source = tables
                .iter()
                .find(|table| {
                    table.global == binding.source_global
                        && common::alias::canonical_table_name(&table.name)
                            == common::alias::canonical_table_name(source_table)
                })
                .ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "Blueprint binding '{}' has missing source table '{}'",
                        binding.field_path, source_table
                    ))
                })?;
            if !source
                .columns
                .iter()
                .any(|column| column.physical_name == *source_column)
            {
                return Err(Status::invalid_argument(format!(
                    "Blueprint binding '{}' has missing source column '{}.{}'",
                    binding.field_path, source_table, source_column
                )));
            }
            if !table.links.iter().any(|link| {
                link.physical_column == binding.column
                    && link.target_global == binding.source_global
                    && common::alias::canonical_table_name(&link.target_table)
                        == common::alias::canonical_table_name(source_table)
            }) {
                return Err(Status::invalid_argument(format!(
                    "Blueprint binding '{}' source does not match its LINK column",
                    binding.field_path
                )));
            }
        }
        if let Some(role) = binding.accounting_role {
            let expected_column =
                crate::capabilities::registry().blueprint_binding_column(table, role.as_str())?;
            if expected_column.as_deref() != Some(binding.column.as_str())
                || binding.source_table.is_some()
            {
                return Err(Status::invalid_argument(format!(
                    "Blueprint binding '{}' has an invalid binding role",
                    binding.field_path
                )));
            }
        }
    }
    let mut enabled_names = HashSet::new();
    for enabled in &blueprint.enabled_templates {
        validate_table_identifier(
            &enabled.root_table,
            TableIdentifierKind::Reference {
                label: "Blueprint enabled-template root",
            },
        )?;
        validate_table_identifier(
            &enabled.input_table_name,
            TableIdentifierKind::Reference {
                label: "Blueprint enabled-template input",
            },
        )?;
        let key = (
            common::alias::canonical_table_name(&enabled.template_name),
            enabled.template_source_sha256.clone(),
        );
        let template = blueprint
            .templates
            .iter()
            .find(|template| {
                common::alias::canonical_table_name(&template.name) == key.0
                    && template.source_sha256 == key.1
            })
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "Enabled template '{}' has no matching source version",
                    enabled.template_name
                ))
            })?;
        if template.input_table_name != enabled.input_table_name {
            return Err(Status::invalid_argument(format!(
                "Enabled template '{}' has inconsistent input-table metadata",
                enabled.template_name
            )));
        }
        let root = tables
            .iter()
            .find(|table| {
                !table.global
                    && common::alias::canonical_table_name(&table.name)
                        == common::alias::canonical_table_name(&enabled.root_table)
            })
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "Enabled template '{}' has missing root table '{}'",
                    enabled.template_name, enabled.root_table
                ))
            })?;
        if !root.create
            || root.root_table.is_some()
            || common::alias::canonical_table_name(&root.name)
                != common::alias::canonical_table_name(&enabled.input_table_name)
        {
            return Err(Status::invalid_argument(format!(
                "Enabled template '{}' does not identify its imported root table",
                enabled.template_name
            )));
        }
        if !enabled_names.insert(key.clone()) {
            return Err(Status::invalid_argument(format!(
                "Blueprint enables template '{}' more than once",
                enabled.template_name
            )));
        }
        for binding in blueprint.invoice_bindings.iter().filter(|binding| {
            common::alias::canonical_table_name(&binding.template_name) == key.0
                && binding.template_source_sha256 == key.1
        }) {
            let table = tables
                .iter()
                .find(|table| {
                    !table.global
                        && common::alias::canonical_table_name(&table.name)
                            == common::alias::canonical_table_name(&binding.table)
                })
                .expect("validated binding table");
            let collection = common::typst_contract::collection_paths(&binding.field_path)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            let in_family = if collection.is_empty() {
                common::alias::canonical_table_name(&table.name)
                    == common::alias::canonical_table_name(&root.name)
            } else {
                table.root_table.as_ref().is_some_and(|name| {
                    common::alias::canonical_table_name(name)
                        == common::alias::canonical_table_name(&root.name)
                })
            };
            if !table.create || !in_family {
                return Err(Status::invalid_argument(
                    "Document bindings must use the imported template's root and child table family",
                ));
            }
        }
        let declared = template_fields
            .get(&key)
            .expect("validated template version");
        let bound = binding_paths
            .iter()
            .filter_map(|(binding_key, path)| (binding_key == &key).then_some(path))
            .collect::<HashSet<_>>();
        if declared.len() != bound.len() || !declared.iter().all(|path| bound.contains(path)) {
            return Err(Status::invalid_argument(format!(
                "Enabled template '{}' does not bind every declared field exactly once",
                enabled.template_name
            )));
        }
    }
    if binding_paths
        .iter()
        .any(|(key, _)| !enabled_names.contains(key))
    {
        return Err(Status::invalid_argument(
            "Blueprint contains invoice bindings for a template that is not enabled",
        ));
    }
    Ok(())
}
async fn load_template_contracts(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    schema_id: i64,
    create_ids: &HashSet<i64>,
    format: DocumentFormat,
) -> Result<
    (
        Vec<TemplateContract>,
        Vec<EnabledTemplateContract>,
        Vec<InvoiceBindingContract>,
    ),
    Status,
> {
    let has_enabled_table = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND table_kind = 'system')",
    ).bind(schema_id).bind(crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
        .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect enabled templates"))?;
    if !has_enabled_table {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let enabled_table = format!(
        "{}.{}",
        quote_identifier(profile_name),
        quote_identifier(crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
    );
    let query = format!(
        r#"SELECT template.template_name, template.input_table_name, version.source_code,
                  version.source_sha256, version.renderer_version, root.table_name
           FROM {enabled_table} enabled
           JOIN document_templates template ON template.id = enabled.template_id
           JOIN document_template_versions version ON version.id = enabled.applied_template_version_id
           JOIN table_definitions root ON root.id = enabled.root_table_definition_id
           WHERE enabled.root_table_definition_id = ANY($1) AND template.format = $2 ORDER BY template.canonical_template_name"#,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(&create_ids.iter().copied().collect::<Vec<_>>())
        .bind(format)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to export enabled templates"))?;
    let mut templates = Vec::new();
    let mut enabled = Vec::new();
    for row in rows {
        let template = TemplateContract {
            name: row.get("template_name"),
            input_table_name: row.get("input_table_name"),
            source_code: row.get("source_code"),
            source_sha256: row.get("source_sha256"),
            renderer_version: row.get("renderer_version"),
        };
        enabled.push(EnabledTemplateContract {
            template_name: template.name.clone(),
            template_source_sha256: template.source_sha256.clone(),
            root_table: row.get("table_name"),
            input_table_name: template.input_table_name.clone(),
        });
        if !templates.iter().any(|existing: &TemplateContract| {
            existing.name == template.name && existing.source_sha256 == template.source_sha256
        }) {
            templates.push(template);
        }
    }
    let bindings_table = provisioning::qualified(profile_name, "document_template_bindings");
    let bindings = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT template.template_name, version.source_sha256, binding.field_path, binding.ordinal,
                  target_table.table_name, target_column.physical_name,
                  source_table.table_name AS source_table, source_column.physical_name AS source_column,
                  binding.accounting_role, COALESCE(source_table.is_global, FALSE) AS source_global
           FROM {bindings_table} binding
           JOIN document_template_versions version ON version.id = binding.template_version_id
           JOIN document_templates template ON template.id = version.template_id
           JOIN table_definitions target_table ON target_table.id = binding.table_definition_id
           JOIN table_definition_columns target_column ON target_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $1 AND binding.table_definition_id = ANY($2)
           ORDER BY template.canonical_template_name, binding.ordinal"#,
    ))).bind(schema_id).bind(&create_ids.iter().copied().collect::<Vec<_>>())
        .fetch_all(&mut **tx).await.map_err(internal("Failed to export invoice bindings"))?
        .into_iter().map(|row| InvoiceBindingContract {
            template_name: row.get("template_name"), template_source_sha256: row.get("source_sha256"),
            field_path: row.get("field_path"), ordinal: row.get("ordinal"), table: row.get("table_name"),
            column: row.get("physical_name"), source_table: row.get("source_table"),
            source_column: row.get("source_column"), source_global: row.get("source_global"), accounting_role: row.get("accounting_role"),
        }).collect();
    templates.sort_by(|left, right| {
        (&left.name, &left.source_sha256).cmp(&(&right.name, &right.source_sha256))
    });
    Ok((templates, enabled, bindings))
}

async fn plan_templates(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &DocumentContract,
    actions: &mut Vec<ActionRecord>,
    format: DocumentFormat,
) -> Result<(), Status> {
    for template in &blueprint.templates {
        let existing = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, input_table_name FROM document_templates WHERE canonical_template_name = lower(btrim($1)) AND format = $2",
        ).bind(&template.name).bind(format).fetch_optional(&mut **tx).await.map_err(internal("Failed to inspect destination template"))?;
        let Some((template_id, input_table_name)) = existing else {
            actions.push(action(
                "create",
                format!("template/{}", template.name),
                "template and tested source version are missing",
            ));
            continue;
        };
        if input_table_name != template.input_table_name {
            actions.push(action(
                "conflict",
                format!("template/{}", template.name),
                "input-table contract differs",
            ));
            continue;
        }
        let same = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS (SELECT 1 FROM document_template_versions
               WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3 AND renderer_version = $4)"#,
        ).bind(template_id).bind(&template.source_sha256).bind(&template.source_code).bind(&template.renderer_version)
            .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect destination template version"))?;
        actions.push(if same {
            action(
                "reuse",
                format!("template/{}/{}", template.name, template.source_sha256),
                "identical immutable source exists",
            )
        } else {
            action(
                "conflict",
                format!("template/{}", template.name),
                "a template with this name exists but the tested source version differs",
            )
        });
    }
    Ok(())
}

async fn plan_enabled_templates(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    target: &str,
    blueprint: &DocumentContract,
    actions: &mut Vec<ActionRecord>,
) -> Result<(), Status> {
    if blueprint.enabled_templates.is_empty() {
        return Ok(());
    }
    let has_table = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND table_kind = 'system')",
    ).bind(schema_id).bind(crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
        .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect destination enabled templates"))?;
    if !has_table {
        return Ok(());
    }
    let qualified = format!(
        "{}.{}",
        quote_identifier(target),
        quote_identifier(crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
    );
    for enabled in &blueprint.enabled_templates {
        let query = format!(
            "SELECT root_table_definition_id FROM {qualified} WHERE lower(btrim(template_name)) = lower(btrim($1))"
        );
        if sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(query))
            .bind(&enabled.template_name)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal("Failed to inspect enabled template collision"))?
            .is_some()
        {
            actions.push(action(
                "conflict",
                format!(
                    "profile/{target}/enabled-template/{}",
                    enabled.template_name
                ),
                "template is already enabled for another destination table family",
            ));
        }
    }
    Ok(())
}

async fn apply_templates(
    tx: &mut Transaction<'_, Postgres>,
    templates: &[TemplateContract],
    format: DocumentFormat,
) -> Result<(HashMap<(String, String), (i64, i64)>, i32, i32), Status> {
    let mut ids = HashMap::new();
    let mut created = 0;
    let mut reused = 0;
    for template in templates {
        if digest(template.source_code.as_bytes()) != template.source_sha256 {
            return Err(Status::invalid_argument(format!(
                "Document template '{}' has an invalid source checksum",
                template.name
            )));
        }
        let existing = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, input_table_name FROM document_templates WHERE canonical_template_name = lower(btrim($1)) AND format = $2 FOR UPDATE",
        ).bind(&template.name).bind(format).fetch_optional(&mut **tx).await.map_err(internal("Failed to lock imported template"))?;
        let template_existed = existing.is_some();
        let template_id = match existing {
            Some((id, input)) if input == template.input_table_name => id,
            Some(_) => return Err(Status::failed_precondition(format!("Document template '{}' changed after preflight", template.name))),
            None => {
                sqlx::query(
                    "INSERT INTO document_templates (template_name, input_table_name, format, created_by) VALUES ($1, $2, $3, NULL) RETURNING id",
                ).bind(&template.name).bind(&template.input_table_name).bind(format).fetch_one(&mut **tx).await
                    .map_err(internal("Failed to create imported template"))?.get("id")
            }
        };
        let existing_version = sqlx::query_scalar::<_, i64>(
            r#"SELECT id FROM document_template_versions
               WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3 AND renderer_version = $4
               ORDER BY version LIMIT 1"#,
        ).bind(template_id).bind(&template.source_sha256).bind(&template.source_code).bind(&template.renderer_version)
            .fetch_optional(&mut **tx).await.map_err(internal("Failed to resolve imported template version"))?;
        let version_id = if let Some(id) = existing_version {
            reused += 1;
            id
        } else if template_existed {
            return Err(Status::failed_precondition(format!(
                "Document template '{}' changed after preflight",
                template.name
            )));
        } else {
            let next_version: i32 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(version), 0)::INT + 1 FROM document_template_versions WHERE template_id = $1",
            ).bind(template_id).fetch_one(&mut **tx).await.map_err(internal("Failed to allocate imported template version"))?;
            let id = sqlx::query(
                r#"INSERT INTO document_template_versions
                   (template_id, version, source_code, source_sha256, renderer_version, created_by)
                   VALUES ($1,$2,$3,$4,$5,NULL) RETURNING id"#,
            )
            .bind(template_id)
            .bind(next_version)
            .bind(&template.source_code)
            .bind(&template.source_sha256)
            .bind(&template.renderer_version)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to create imported template version"))?
            .get("id");
            created += 1;
            id
        };
        ids.insert(
            (
                common::alias::canonical_table_name(&template.name),
                template.source_sha256.clone(),
            ),
            (template_id, version_id),
        );
    }
    Ok((ids, created, reused))
}

async fn apply_enabled_templates(
    tx: &mut Transaction<'_, Postgres>,
    _schema_id: i64,
    target: &str,
    blueprint: &DocumentContract,
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    if blueprint.enabled_templates.is_empty() {
        return Ok(());
    }
    let qualified = format!(
        "{}.{}",
        quote_identifier(target),
        quote_identifier(crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME)
    );
    for enabled in &blueprint.enabled_templates {
        let (template_id, version_id) = template_ids
            .get(&(
                common::alias::canonical_table_name(&enabled.template_name),
                enabled.template_source_sha256.clone(),
            ))
            .copied()
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Enabled template '{}' was not resolved",
                    enabled.template_name
                ))
            })?;
        let root_id = table_id(table_ids, false, &enabled.root_table)?;
        let query = format!(
            r#"INSERT INTO {qualified}
               (template_id, applied_template_version_id, template_name, input_table_name, root_table_definition_id)
               VALUES ($1,$2,$3,$4,$5)"#,
        );
        sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(template_id)
            .bind(version_id)
            .bind(&enabled.template_name)
            .bind(&enabled.input_table_name)
            .bind(root_id)
            .execute(&mut **tx)
            .await
            .map_err(internal("Failed to enable imported template"))?;
    }
    Ok(())
}

async fn apply_invoice_bindings(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    target: &str,
    blueprint: &DocumentContract,
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    let bindings_table = provisioning::qualified(target, "document_template_bindings");
    for binding in &blueprint.invoice_bindings {
        let (_, version_id) = template_ids
            .get(&(
                common::alias::canonical_table_name(&binding.template_name),
                binding.template_source_sha256.clone(),
            ))
            .copied()
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Invoice binding template '{}' was not resolved",
                    binding.template_name
                ))
            })?;
        let target_table_id = table_id(table_ids, false, &binding.table)?;
        let target_column_id = find_column_id(tx, target_table_id, &binding.column).await?;
        let (source_table_id, source_column_id) =
            match (&binding.source_table, &binding.source_column) {
                (Some(table), Some(column)) => {
                    let table_id = table_id(table_ids, binding.source_global, table)?;
                    (
                        Some(table_id),
                        Some(find_column_id(tx, table_id, column).await?),
                    )
                }
                (None, None) => (None, None),
                _ => {
                    return Err(Status::invalid_argument(format!(
                        "Invoice binding '{}' has an incomplete source",
                        binding.field_path
                    )));
                }
            };
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"INSERT INTO {bindings_table}
               (schema_id, template_version_id, field_path, ordinal, table_definition_id,
                column_definition_id, source_table_definition_id, source_column_definition_id, accounting_role)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)"#,
        ))).bind(schema_id).bind(version_id).bind(&binding.field_path).bind(binding.ordinal)
            .bind(target_table_id).bind(target_column_id).bind(source_table_id).bind(source_column_id)
            .bind(&binding.accounting_role).execute(&mut **tx).await
            .map_err(internal("Failed to create imported invoice binding"))?;
    }
    Ok(())
}

async fn find_column_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical_name: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
    ).bind(table_id).bind(physical_name).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to resolve imported column"))?
        .ok_or_else(|| Status::failed_precondition(format!("Imported column '{physical_name}' was not found")))
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn digest(bytes: &[u8]) -> String {
    repo::sha256_bytes(bytes)
}
fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}
fn action(
    kind: impl Into<String>,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> ActionRecord {
    ActionRecord {
        action: kind.into(),
        resource: resource.into(),
        detail: detail.into(),
    }
}
fn validate_physical_identifier(value: &str, kind: &str) -> Result<(), Status> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(Status::invalid_argument(format!(
            "{kind} '{value}' is not a safe PostgreSQL identifier"
        )));
    }
    Ok(())
}
fn table_id(ids: &BlueprintTableIds, global: bool, name: &str) -> Result<i64, Status> {
    ids.get(&(global, common::alias::canonical_table_name(name)))
        .copied()
        .ok_or_else(|| Status::invalid_argument(format!("Missing imported table '{name}'")))
}

pub(crate) async fn copy_bindings(
    tx: &mut Transaction<'_, Postgres>,
    source_profile: &str,
    context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    version_id: i64,
) -> Result<(), Status> {
    let source = provisioning::qualified(source_profile, "document_template_bindings");
    let target = provisioning::qualified(context.target_profile_name, "document_template_bindings");
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT binding.*, target_table.table_name, target_column.physical_name,
                  source_table.table_name AS source_table, source_table.is_global AS source_global,
                  source_column.physical_name AS source_column
           FROM {source} binding
           JOIN table_definitions target_table ON target_table.id = binding.table_definition_id
           JOIN table_definition_columns target_column ON target_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.template_version_id = $1 ORDER BY binding.ordinal"#,
    ))).bind(version_id).fetch_all(&mut **tx).await.map_err(internal("Failed to load copied document bindings"))?;
    for row in rows {
        let table_name: String = row.try_get("table_name").map_err(crate::error::internal)?;
        let table = copied_table_id(tx, context.target_schema_id, &table_name).await?;
        let physical: String = row
            .try_get("physical_name")
            .map_err(crate::error::internal)?;
        let column = find_column_id(tx, table, &physical).await?;
        let source_id: Option<i64> = row
            .try_get("source_table_definition_id")
            .map_err(crate::error::internal)?;
        let source_column_id: Option<i64> = row
            .try_get("source_column_definition_id")
            .map_err(crate::error::internal)?;
        let global: Option<bool> = row
            .try_get("source_global")
            .map_err(crate::error::internal)?;
        let (source_id, source_column_id) = if source_id.is_some() && global == Some(false) {
            let name: String = row
                .try_get("source_table")
                .map_err(crate::error::internal)?;
            let physical: String = row
                .try_get("source_column")
                .map_err(crate::error::internal)?;
            let source_id = copied_table_id(tx, context.target_schema_id, &name).await?;
            (
                Some(source_id),
                Some(find_column_id(tx, source_id, &physical).await?),
            )
        } else {
            (source_id, source_column_id)
        };
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {target} (schema_id, template_version_id, field_path, ordinal, table_definition_id, column_definition_id, source_table_definition_id, source_column_definition_id, accounting_role) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        ))).bind(context.target_schema_id).bind(version_id)
            .bind(row.try_get::<String, _>("field_path").map_err(crate::error::internal)?)
            .bind(row.try_get::<i32, _>("ordinal").map_err(crate::error::internal)?)
            .bind(table).bind(column).bind(source_id).bind(source_column_id)
            .bind(row.try_get::<Option<AccountingBindingRole>, _>("accounting_role").map_err(crate::error::internal)?)
            .execute(&mut **tx).await.map_err(internal("Failed to copy document binding"))?;
    }
    Ok(())
}

async fn copied_table_id(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND canonical_table_name = $2 AND deleted = FALSE")
        .bind(schema_id).bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to resolve copied document table"))?
        .ok_or_else(|| Status::failed_precondition(format!("Copy the document's required table '{name}' into the destination profile as well")))
}
