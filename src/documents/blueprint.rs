use super::{DocumentFormat, attached::Place, repo};
use crate::capabilities::contracts::BlueprintActionKind;
use crate::capabilities::contracts::ModuleColumnRole;
use crate::capabilities::contracts::{
    BlueprintAction as ActionRecord, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext,
    BlueprintStep, BlueprintTableIds, ProfileBlueprint,
};
use crate::capabilities::TableContract;
use common::blueprint::{BlueprintSettings, TableDeclaration};
use crate::digest::sha256_hex;
use crate::table_definition::operations::post_table_definition::{
    TableIdentifierKind, validate_table_identifier,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub(crate) struct DocumentBlueprint;

impl DocumentBlueprint {
    fn decode(&self, settings: &BlueprintSettings) -> Result<DocumentContract, Status> {
        let value = settings.get(super::ID).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-2c34b174b6c2")
        })?;
        serde_json::from_value(value.clone()).map_err(|error| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-b3309eb81145",
                &[("detail0", format!("{}", error))],
            )
        })
    }
}

impl ProfileBlueprint for DocumentBlueprint {
    type ImportOperation = DocumentOperation;
    fn fields(&self) -> &'static [&'static str] {
        &[super::ID]
    }

    fn template_count(&self, settings: &BlueprintSettings) -> Result<usize, Status> {
        Ok(self.decode(settings)?.templates.len())
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        let contract = self.decode(settings)?;
        for template in &contract.templates {
            template.format.fields(&template.source_code)?;
            template.format.validate_renderer(&template.renderer_version)?;
            super::templates::validate_pdf_layout(template.format, template.pdf_layout.as_ref())?;
            if sha256_hex(template.source_code.as_bytes()) != template.source_sha256 {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1cb0d6d73ecb",
                ));
            }
        }
        Ok(())
    }

    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        created: &crate::capabilities::CreatedTables,
    ) -> Result<(), Status> {
        validate_contract(&self.decode(settings)?, tables, created)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let profile: String = crate::catalog::repo::profiles::name_by_id(&mut **tx, schema_id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(internal("Failed to resolve exported document profile"))?;
        super::format::require_on(&mut **tx, &profile).await?;
        // A template on shared tables belongs to the profile, not to one of its tables.
        let whole: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT 1 FROM table_definitions
                                WHERE schema_id = $1 AND NOT deleted AND table_kind = 'dynamic' AND id <> ALL($2))",
        ).bind(schema_id).bind(table_ids).fetch_one(&mut **tx).await
            .map_err(internal("Failed to inspect exported tables"))?;
        let (templates, enabled_templates, invoice_bindings) =
            load_template_contracts(tx, schema_id, &table_ids.iter().copied().collect(), whole)
                .await?;
        let value = serde_json::to_value(DocumentContract {
            templates,
            enabled_templates,
            invoice_bindings,
        })
        .map_err(|error| crate::error::internal(error.to_string()))?;
        Ok(BlueprintSettings::from([(
            super::ID.into(),
            value,
        )]))
    }

    async fn export_companions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<Vec<(i64, i64)>, Status> {
        sqlx::query_as(
            "SELECT active.root_table_definition_id, writer.table_definition_id
             FROM active_templates active
             JOIN doc_templates template ON template.id = active.template_id
             JOIN doc_issue_rules rule ON rule.enabled_id = active.id
             JOIN table_definition_columns writer ON writer.id = rule.posting_column_id
             WHERE active.schema_id = $1 AND template.schema_id = doc_library_schema_id()
             UNION
             SELECT active.root_table_definition_id, link.table_definition_id
             FROM active_templates active
             JOIN doc_templates template ON template.id = active.template_id
             CROSS JOIN LATERAL jsonb_to_recordset(active.existing_tables) AS list(link_column_id BIGINT)
             JOIN table_definition_columns link ON link.id = list.link_column_id
             WHERE active.schema_id = $1 AND template.schema_id = doc_library_schema_id()",
        ).bind(schema_id).fetch_all(&mut **tx).await
            .map_err(internal("Failed to load document posting and list tables"))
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
        let rows = sqlx::query_as::<_, (i64, String)>(
            r#"SELECT DISTINCT binding.source_table_definition_id, 'document template binding'::text
               FROM doc_bindings binding
               JOIN doc_versions version ON version.id = binding.template_version_id AND version.schema_id = doc_library_schema_id()
               JOIN table_definitions definition ON definition.id = binding.table_definition_id AND definition.deleted = FALSE
               WHERE binding.schema_id = $1 AND definition.schema_id = $1
                 AND definition.canonical_table_name = $2 AND binding.source_table_definition_id IS NOT NULL"#,
        )
        .bind(schema_id)
        .bind(common::alias::canonical_table_name(&table.name))
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to load document dependencies"))?;
        Ok(rows)
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<DocumentOperation>>, Status> {
        let mut contract = self.decode(settings)?;
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('doc_templates') IS NOT NULL")
                .fetch_one(&mut **tx)
                .await
                .map_err(internal("Failed to inspect document storage"))?;
        let mut operations = vec![BlueprintStep::Execute(DocumentOperation::Initialize)];
        plan_templates(tx, &mut contract, &mut operations, installed).await?;
        // The columns are checked once the tables exist. A table missing from the
        // file is already a conflict in the review.
        for enabled in &contract.enabled_templates {
            let Some(attachment) = &enabled.existing_tables else { continue };
            let main = (&attachment.root_table, Place::Main);
            for (name, place) in std::iter::once(main).chain(attachment.lists.iter().map(|list| (&list.table_name, Place::List))) {
                let created = !(enabled.root_global && place == Place::Main)
                    && context.tables.iter().any(|table| !table.global && table.create && table.name == *name);
                if !created && !(enabled.root_global && super::attached::table_id(tx, 0, name, place).await?.is_some()) {
                    operations.push(BlueprintStep::Conflict {
                        resource: format!("template/{}", enabled.template_name),
                        detail: if enabled.root_global {
                            crate::i18n::text_args("server-document-input-table", &[("table", name.clone())])
                        } else {
                            crate::i18n::text_args("server-template-31871f2ef07c", &[("v0", name.clone())])
                        },
                    });
                }
            }
        }
        plan_document_configuration(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            context.created_tables,
            &contract,
            &mut operations,
        )
        .await?;
        operations.push(BlueprintStep::Execute(DocumentOperation::Verify { contract }));
        Ok(operations)
    }
}

#[derive(Serialize)]
pub(crate) enum DocumentOperation {
    Initialize,
    Template {
        template: TemplateContract,
        resolution: TemplateResolution,
    },
    Enable {
        template: TemplateContract,
        enabled: EnabledTemplateContract,
        created: Vec<String>,
    },
    Bind {
        template: TemplateContract,
        binding: InvoiceBindingContract,
        attached: bool,
    },
    Verify {
        contract: DocumentContract,
    },
}

#[derive(Serialize)]
pub(crate) enum TemplateResolution {
    Create,
    Reuse { template_id: i64, version_id: i64 },
}

impl BlueprintOperation for DocumentOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::Initialize => BlueprintImportPhase::BeforeTables,
            _ => BlueprintImportPhase::AfterTables,
        }
    }

    fn action(&self) -> ActionRecord {
        match self {
            Self::Initialize => action(
                BlueprintActionKind::Add,
                format!("profile/{}/configuration-tables", super::ID),
                "ensure document configuration tables",
            ),
            Self::Template {
                template,
                resolution,
            } => action(
                match resolution {
                    TemplateResolution::Create => BlueprintActionKind::Create,
                    TemplateResolution::Reuse { .. } => BlueprintActionKind::Reuse,
                },
                format!("template/{}/{}", template.name, template.source_sha256),
                "immutable document template revision",
            ),
            Self::Enable { enabled, .. } => action(
                BlueprintActionKind::Add,
                format!("profile/enabled-template/{}", enabled.template_name),
                crate::i18n::text_args(
                    "server-detail-53a72b2012c4",
                    &[("v0", format!("{}", enabled.root_table))],
                ),
            ),
            Self::Bind { binding, .. } => action(
                BlueprintActionKind::Add,
                format!(
                    "profile/binding/{}/{}",
                    binding.template_name, binding.field_path
                ),
                format!("bind '{}.{}'", binding.table, binding.column),
            ),
            Self::Verify { .. } => action(
                BlueprintActionKind::Reuse,
                format!("profile/{}/verification", super::ID),
                "verify imported document configuration",
            ),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        match self {
            Self::Initialize => {
                crate::capabilities::runtime::configuration::activate_module(
                    tx,
                    crate::capabilities::contracts::ModuleContext {
                        schema_id: context.target_schema_id,
                        profile_name: context.target_profile_name,
                        global: false,
                    },
                    super::ID,
                )
                .await?;
                let rows = sqlx::query!(
                    r#"SELECT definition.table_name, definition.id FROM table_definitions definition
                     JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
                     WHERE definition.deleted = FALSE
                       AND definition.schema_id = $1 AND binding.owner_module = $2"#,
                    context.target_schema_id,
                    super::ID,
                ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
                return Ok(BlueprintApplyResult {
                    table_ids: rows
                        .into_iter()
                        .map(|row| ((false, row.table_name), row.id))
                        .collect(),
                    ..Default::default()
                });
            }
            Self::Template {
                template,
                resolution,
            } => return execute_template(tx, template, resolution).await,
            Self::Enable {
                template,
                enabled,
                created,
            } => {
                let ids = resolve_template_ids(tx, template).await?;
                let created = created.iter().map(|name| table_id(context.table_ids, false, name))
                    .collect::<Result<Vec<_>, _>>()?;
                apply_enabled_templates(
                    tx,
                    context.target_schema_id,
                    std::slice::from_ref(enabled),
                    &created,
                    context.table_ids,
                    &ids,
                )
                .await?;
            }
            Self::Bind {
                template,
                binding,
                attached,
            } => {
                let ids = resolve_template_ids(tx, template).await?;
                apply_invoice_bindings(
                    tx,
                    context.target_schema_id,
                    std::slice::from_ref(binding),
                    *attached,
                    context.table_ids,
                    &ids,
                )
                .await?;
            }
            Self::Verify { contract } => {
                super::tables::reindex_configuration(tx, context.target_profile_name).await?;
                let create_ids = context
                    .tables
                    .iter()
                    .filter(|table| !table.global && table.create)
                    .map(|table| context.table_id(table))
                    .collect::<Result<HashSet<_>, _>>()?;
                let (mut templates, mut enabled_templates, mut invoice_bindings) =
                    load_template_contracts(tx, context.target_schema_id, &create_ids, true)
                        .await?;
                // The profile can have its own templates on the same tables.
                let imported = |name: &str| contract.templates.iter().any(|template| template.name == name);
                templates.retain(|template| imported(&template.name));
                enabled_templates.retain(|enabled| imported(&enabled.template_name));
                invoice_bindings.retain(|binding| imported(&binding.template_name));
                let mut actual = DocumentContract {
                    templates,
                    enabled_templates,
                    invoice_bindings,
                };
                let mut expected = contract.clone();
                normalize_contract(&mut actual);
                normalize_contract(&mut expected);
                if actual != expected {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-a15193dfc040",
                    ));
                }
            }
        }
        Ok(BlueprintApplyResult::default())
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
    for binding in &mut contract.invoice_bindings {
        binding.column = common::alias::canonical_alias(&binding.column);
        if let Some(column) = &mut binding.source_column {
            *column = common::alias::canonical_alias(column);
        }
        for step in &mut binding.later_columns {
            step.column = common::alias::canonical_alias(&step.column);
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DocumentContract {
    templates: Vec<TemplateContract>,
    enabled_templates: Vec<EnabledTemplateContract>,
    invoice_bindings: Vec<InvoiceBindingContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TemplateContract {
    format: DocumentFormat,
    name: String,
    input_table_name: String,
    source_code: String,
    source_sha256: String,
    renderer_version: String,
    #[serde(default)]
    pdf_layout: Option<common::text_pdf::TextPdfLayout>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EnabledTemplateContract {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issue_closure: Option<common::proto::kompress::document_data::IssueClosure>,
    template_name: String,
    template_source_sha256: String,
    root_table: String,
    /// The main table is shared by all profiles and exists before the import.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    root_global: bool,
    input_table_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    existing_tables: Option<common::proto::kompress::document_data::TextTemplateAttachment>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InvoiceBindingContract {
    template_name: String,
    template_source_sha256: String,
    field_path: String,
    ordinal: i32,
    table: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    table_global: bool,
    column: String,
    source_table: Option<String>,
    source_column: Option<String>,
    source_global: bool,
    /// The columns a longer name goes on through, after the source column.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    later_columns: Vec<LaterColumnContract>,
    module_role: Option<ModuleColumnRole>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LaterColumnContract {
    table: String,
    column: String,
    global: bool,
}

fn validate_contract(
    blueprint: &DocumentContract,
    tables: &[TableDeclaration],
    created: &crate::capabilities::CreatedTables,
) -> Result<(), Status> {
    let mut template_versions = HashSet::new();
    let mut template_fields = HashMap::new();
    for template in &blueprint.templates {
        if template.name.trim().is_empty()
            || template.name.len() > 512
            || template.name != template.name.trim()
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-43f678edd921",
            ));
        }
        validate_table_identifier(
            &template.input_table_name,
            TableIdentifierKind::Reference {
                label: "Blueprint template input table",
            },
        )?;
        if sha256_hex(template.source_code.as_bytes()) != template.source_sha256 {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-0204e47e00e7",
                &[("v0", format!("{}", template.name))],
            ));
        }
        if template.source_code.is_empty() || template.source_code.len() > 1024 * 1024 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-f7ca67248a79",
            ));
        }
        let fields = template.format.fields(&template.source_code)?;
        template.format.validate_renderer(&template.renderer_version)?;
        super::templates::validate_pdf_layout(template.format, template.pdf_layout.as_ref())?;
        if !template_versions.insert((
            common::alias::canonical_table_name(&template.name),
            template.source_sha256.clone(),
        )) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-747eb29bc215",
                &[("v0", format!("{}", template.name))],
            ));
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
        if binding.ordinal < 0
            || (binding.source_global && binding.source_table.is_none())
            || binding.source_table.is_some() != binding.source_column.is_some()
            || (binding.source_table.is_none() && !binding.later_columns.is_empty())
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-b74a38e67fef",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
        let template_key = (
            common::alias::canonical_table_name(&binding.template_name),
            binding.template_source_sha256.clone(),
        );
        if !template_fields.contains_key(&template_key) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-fc9543550a0a",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
        if !binding_paths.insert((template_key.clone(), binding.field_path.clone()))
            || !binding_ordinals.insert((template_key.clone(), binding.ordinal))
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-9986537acf4c",
                &[("v0", format!("{}", binding.field_path))],
            ));
        }
        let declared = tables
            .iter()
            .find(|table| {
                table.global == binding.table_global
                    && common::alias::canonical_table_name(&table.name)
                        == common::alias::canonical_table_name(&binding.table)
            });
        // A shared table need not be in the file. Its columns are checked when the field is bound.
        if declared.is_none() && binding.table_global && binding.module_role.is_none() {
            continue;
        }
        let table = declared.ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-059c4be568cd",
                    &[
                        ("v0", format!("{}", binding.field_path)),
                        ("v1", format!("{}", binding.table)),
                    ],
                )
            })?;
        if created.column(table, &binding.column).is_none() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-89c93a7a99df",
                &[
                    ("v0", format!("{}", binding.field_path)),
                    ("v1", format!("{}", binding.table)),
                    ("v2", format!("{}", binding.column)),
                ],
            ));
        }
        let first = binding.source_table.as_ref().zip(binding.source_column.as_ref())
            .map(|(table, column)| (binding.source_global, table, column));
        let later = binding.later_columns.iter().map(|step| (step.global, &step.table, &step.column));
        let (mut owner, mut link) = (table, &binding.column);
        for (source_global, source_table, source_column) in first.into_iter().chain(later) {
            validate_table_identifier(
                source_table,
                TableIdentifierKind::Reference {
                    label: "Blueprint binding source table",
                },
            )?;
            // A local table's link reaches a local table of that name first.
            let reaches_local = |target: &str| {
                !owner.global && tables.iter().any(|table| {
                    !table.global
                        && common::alias::canonical_table_name(&table.name)
                            == common::alias::canonical_table_name(target)
                })
            };
            let linked = created
                .column(owner, link)
                .and_then(|column| column.field_type.link_target())
                .is_some_and(|target| {
                    common::alias::canonical_table_name(target)
                        == common::alias::canonical_table_name(source_table)
                        && !(source_global && reaches_local(target))
                });
            let Some(source) = tables
                .iter()
                .find(|table| {
                    table.global == source_global
                        && common::alias::canonical_table_name(&table.name)
                            == common::alias::canonical_table_name(source_table)
                })
            else {
                // A blueprint does not declare the tables of modules. Their
                // columns are checked when the field is bound.
                if linked {
                    break;
                }
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-3431531280b0",
                    &[
                        ("v0", format!("{}", binding.field_path)),
                        ("v1", format!("{}", source_table)),
                    ],
                ));
            };
            if created.column(source, source_column).is_none() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-783c5df3e1d0",
                    &[
                        ("v0", format!("{}", binding.field_path)),
                        ("v1", format!("{}", source_table)),
                        ("v2", format!("{}", source_column)),
                    ],
                ));
            }
            if !linked {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-343fe01e1317",
                    &[("v0", format!("{}", binding.field_path))],
                ));
            }
            (owner, link) = (source, source_column);
        }
        if let Some(role) = binding.module_role {
            let expected_column =
                crate::capabilities::registry().blueprint_binding_column(table, role)?;
            if !expected_column.as_deref().is_some_and(|column| {
                common::alias::canonical_alias(column)
                    == common::alias::canonical_alias(&binding.column)
            })
                || binding.source_table.is_some()
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-69acfb9a3634",
                    &[("v0", format!("{}", binding.field_path))],
                ));
            }
        }
    }
    if blueprint.enabled_templates.is_empty() && binding_paths.is_empty() {
        return Ok(());
    }
    // Check declared parent links against the actual columns.
    let mut owners = HashMap::new();
    for table in tables.iter().filter(|table| !table.global && table.create) {
        let Some(alias) = &table.lifecycle_policy.owner_link_column else { continue };
        let parent = created.column(table, alias)
            .and_then(|column| column.field_type.link_target())
            .ok_or_else(crate::table_definition::lifecycle_policy::invalid_owner)?;
        owners.insert(
            common::alias::canonical_table_name(&table.name),
            common::alias::canonical_table_name(parent),
        );
    }
    let mut enabled_names = HashMap::new();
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
        if !template_fields.contains_key(&key) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-88cede8029ac",
                &[("v0", enabled.template_name.clone())],
            ));
        }
        let root = tables
            .iter()
            .find(|table| {
                !table.global
                    && common::alias::canonical_table_name(&table.name)
                        == common::alias::canonical_table_name(&enabled.root_table)
            })
            .filter(|_| !enabled.root_global);
        if root.is_none() && !enabled.root_global {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-7995fa69ab18",
                &[
                    ("v0", format!("{}", enabled.template_name)),
                    ("v1", format!("{}", enabled.root_table)),
                ],
            ));
        }
        let main = root.map_or(&enabled.root_table, |root| &root.name);
        if root.map_or(enabled.existing_tables.is_none(), |root| !root.create
            || (enabled.existing_tables.is_none() && (root.root_table.is_some() || root.lifecycle_policy.owner_link_column.is_some())))
            || common::alias::canonical_table_name(main)
                != common::alias::canonical_table_name(&enabled.input_table_name)
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-7b14c413eb53",
                &[("v0", format!("{}", enabled.template_name))],
            ));
        }
        if let Some(rule) = &enabled.issue_closure {
            let root = root.ok_or_else(super::issue::invalid)?;
            let writer = tables.iter().find(|table| !table.global && table.name == rule.posting_table)
                .ok_or_else(super::issue::invalid)?;
            let state = created.column(root, &rule.state_column)
                .and_then(|column| column.field_type.enum_ledger_options())
                .ok_or_else(super::issue::invalid)?;
            let link = writer.columns.iter().find(|column| column.name == rule.link_column && column.unique)
                .and_then(|column| column.field_type.as_ref()?.link_target())
                .ok_or_else(super::issue::invalid)?;
            let source = writer.columns.iter().find(|column| column.name == rule.posting_column)
                .ok_or_else(super::issue::invalid)?;
            if !link.eq_ignore_ascii_case(&root.name)
                || state.position(&rule.when_state).is_none() || state.is_final(&rule.when_state)
                || !state.is_final(&rule.final_state)
                || !matches!(source.ledger_postings.as_slice(), [posting]
                    if posting.target_column == rule.state_column && posting.link_column == rule.link_column
                        && posting.date_column.is_some())
            {
                return Err(super::issue::invalid());
            }
        }
        if enabled_names.insert(key.0.clone(), key.1.clone()).is_some() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-e971e060b650",
                &[("v0", format!("{}", enabled.template_name))],
            ));
        }
        let root_name = common::alias::canonical_table_name(main);
        if let Some(attachment) = &enabled.existing_tables {
            if attachment.root_table != *main {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-190074930fde"));
            }
            // These links need not be lifecycle owners. Each list only has to
            // link to its parent, and each field to start from its own table.
            let table_of = |scope: &str| if scope.is_empty() { Some(&attachment.root_table) } else {
                attachment.lists.iter().find(|list| list.collection_path == scope).map(|list| &list.table_name)
            };
            for list in &attachment.lists {
                let parent = common::typst_contract::collection_paths(&list.collection_path)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?
                    .into_iter().rev().nth(1).unwrap_or_default();
                let table = tables.iter().find(|table| (enabled.root_global || !table.global) && table.name == list.table_name);
                if table.is_none() && enabled.root_global {
                    continue;
                }
                let table = table.ok_or_else(|| crate::i18n::status_args(
                        tonic::Code::FailedPrecondition, "server-template-31871f2ef07c", &[("v0", list.table_name.clone())],
                    ))?;
                let target = created.column(table, &list.parent_link).and_then(|column| column.field_type.link_target());
                if !table_of(&parent).zip(target).is_some_and(|(parent, target)| {
                    common::alias::canonical_table_name(parent) == common::alias::canonical_table_name(target)
                }) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument, "server-document-list-link",
                        &[("list", list.collection_path.clone()), ("table", list.table_name.clone()), ("column", list.parent_link.clone())],
                    ));
                }
            }
            for binding in blueprint.invoice_bindings.iter().filter(|binding| {
                common::alias::canonical_table_name(&binding.template_name) == key.0
                    && binding.template_source_sha256 == key.1
            }) {
                let scope = common::typst_contract::collection_paths(&binding.field_path)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?.pop().unwrap_or_default();
                if table_of(&scope) != Some(&binding.table) {
                    return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-190074930fde"));
                }
            }
        }
        let declared = template_fields
            .get(&key)
            .expect("validated template revision");
        let bound = blueprint.invoice_bindings.iter()
            .filter(|binding| {
                common::alias::canonical_table_name(&binding.template_name) == key.0
                    && binding.template_source_sha256 == key.1
            })
            .map(|binding| binding.field_path.clone())
            .collect::<Vec<_>>();
        // The template shows a subset of the bound fields.
        super::table_definition::group_fields_by_scope(bound.clone())?;
        if !declared.iter().all(|path| bound.contains(path)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-af794fb6a8bb",
                &[("v0", format!("{}", enabled.template_name))],
            ));
        }
        if enabled.existing_tables.is_some() {
            continue;
        }
        let mut family = HashSet::from([root_name.clone()]);
        for table in tables.iter().filter(|table| !table.global && table.create) {
            if table.root_table.as_ref().is_some_and(|name| {
                common::alias::canonical_table_name(name) == root_name
            }) {
                family.insert(common::alias::canonical_table_name(&table.name));
            }
        }
        if owners.iter().any(|(child, parent)| family.contains(child) != family.contains(parent)) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        let mut scopes = HashMap::from([(String::new(), root_name.clone())]);
        for binding in blueprint.invoice_bindings.iter().filter(|binding| {
            common::alias::canonical_table_name(&binding.template_name) == key.0
                && binding.template_source_sha256 == key.1
        }) {
            let mut name = common::alias::canonical_table_name(&binding.table);
            let collection = common::typst_contract::collection_paths(&binding.field_path)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            // An intermediate collection can have no fields of its own.
            for path in collection.into_iter().rev().chain(std::iter::once(String::new())) {
                if !family.contains(&name) || path.is_empty() != (name == root_name)
                    || scopes.insert(path, name.clone()).is_some_and(|previous| previous != name)
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-190074930fde",
                    ));
                }
                let Some(parent) = owners.get(&name) else { break };
                name = parent.clone();
            }
        }
    }
    if binding_paths
        .iter()
        .any(|(key, _)| enabled_names.get(&key.0) != Some(&key.1))
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-20808942782c",
        ));
    }
    Ok(())
}
async fn load_template_contracts(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    create_ids: &HashSet<i64>,
    shared: bool,
) -> Result<
    (
        Vec<TemplateContract>,
        Vec<EnabledTemplateContract>,
        Vec<InvoiceBindingContract>,
    ),
    Status,
> {
    let has_enabled_table = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM table_definitions WHERE deleted = FALSE AND schema_id = $1 AND table_name = $2 AND table_kind <> 'dynamic') AS "exists!""#,
        schema_id,
        crate::documents::ENABLED_DOCUMENT_TEMPLATES_TABLE_NAME,
    )
        .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect enabled templates"))?;
    if !has_enabled_table {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let query = r#"SELECT enabled.template_id, template.template_name, template.input_table_name, template.format, version.source_code,
                  version.source_sha256, version.renderer_version, version.pdf_layout, root.table_name, root.is_global,
                  enabled.applied_template_version_id
           FROM active_templates enabled
           JOIN doc_templates template ON template.id = enabled.template_id
           JOIN doc_versions version ON version.id = enabled.applied_template_version_id
           JOIN table_definitions root ON root.id = enabled.root_table_definition_id AND root.deleted = FALSE
           WHERE enabled.schema_id = $2 AND (enabled.root_table_definition_id = ANY($1) OR (root.is_global AND $3))
             AND template.schema_id = doc_library_schema_id()
           ORDER BY template.canonical_template_name"#;
    let rows = sqlx::query(query)
        .bind(&create_ids.iter().copied().collect::<Vec<_>>())
        .bind(schema_id)
        .bind(shared)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal("Failed to export enabled templates"))?;
    let mut templates = Vec::new();
    let mut enabled = Vec::new();
    for row in rows {
        let template = TemplateContract {
            format: row.get("format"),
            name: row.get("template_name"),
            input_table_name: row.get("input_table_name"),
            source_code: row.get("source_code"),
            source_sha256: row.get("source_sha256"),
            renderer_version: row.get("renderer_version"),
            pdf_layout: row.get::<Option<sqlx::types::Json<common::text_pdf::TextPdfLayout>>, _>("pdf_layout").map(|value| value.0),
        };
        enabled.push(EnabledTemplateContract {
            issue_closure: super::issue::read(tx, schema_id, row.get("template_id")).await?,
            template_name: template.name.clone(),
            template_source_sha256: template.source_sha256.clone(),
            root_table: row.get("table_name"),
            root_global: row.get("is_global"),
            input_table_name: row.get("table_name"),
            existing_tables: repo::attachment(tx, schema_id, row.get("applied_template_version_id")).await?,
        });
        if !templates.iter().any(|existing: &TemplateContract| {
            existing.name == template.name && existing.source_sha256 == template.source_sha256
        }) {
            templates.push(template);
        }
    }
    // A list table can be exported without the main table of its template.
    let exported = |name: &str| enabled.iter().any(|saved: &EnabledTemplateContract| saved.template_name == name);
    let mut later_columns = HashMap::<(String, String), Vec<LaterColumnContract>>::new();
    let steps = sqlx::query_as::<_, (i64, bool, String, String, Option<String>, Option<bool>, Option<String>)>(
        "SELECT active.applied_template_version_id, active.existing_tables IS NOT NULL, active.template_name,
                binding.field_path, source.table_name, source.is_global, source_column.display_name
         FROM active_templates active
         JOIN doc_bindings binding ON binding.schema_id = active.schema_id
           AND binding.template_version_id = active.applied_template_version_id
         CROSS JOIN LATERAL unnest(binding.later_column_ids) WITH ORDINALITY step(id, place)
         LEFT JOIN (table_definition_columns source_column
                    JOIN table_definitions source ON source.id = source_column.table_definition_id AND NOT source.deleted)
           ON source_column.id = step.id
         WHERE active.schema_id = $1 ORDER BY binding.ordinal, step.place",
    ).bind(schema_id).fetch_all(&mut **tx).await.map_err(internal("Failed to export invoice binding columns"))?;
    for (version, attached, template, field, table, global, column) in steps {
        if !exported(&template) {
            continue;
        }
        let (Some(table), Some(global), Some(column)) = (table, global, column) else {
            return Err(repo::lost_column(tx, version, attached, &field).await);
        };
        later_columns.entry((template, field)).or_default().push(LaterColumnContract { table, column, global });
    }
    let binding_table_ids = create_ids.iter().copied().collect::<Vec<_>>();
    let bindings = sqlx::query!(
        r#"SELECT template.template_name, version.source_sha256, binding.field_path, binding.ordinal,
                  target_table.table_name, target_table.is_global, target_column.display_name,
                  source_table.table_name AS "source_table?", source_column.display_name AS "source_column?",
                  binding.module_role AS "module_role: ModuleColumnRole", COALESCE(source_table.is_global, FALSE) AS "source_global!"
           FROM doc_bindings binding
           JOIN active_templates active ON active.schema_id = binding.schema_id
             AND active.applied_template_version_id = binding.template_version_id
           JOIN doc_versions version ON version.id = binding.template_version_id
           JOIN doc_templates template ON template.id = version.template_id
           JOIN table_definitions target_table ON target_table.id = binding.table_definition_id
           JOIN table_definition_columns target_column ON target_column.id = binding.column_definition_id
           LEFT JOIN table_definitions source_table ON source_table.id = binding.source_table_definition_id
           LEFT JOIN table_definition_columns source_column ON source_column.id = binding.source_column_definition_id
           WHERE binding.schema_id = $1 AND template.schema_id = doc_library_schema_id()
             AND (binding.table_definition_id = ANY($2::bigint[]) OR target_table.is_global)
           ORDER BY template.canonical_template_name, binding.ordinal"#,
        schema_id,
        binding_table_ids.as_slice(),
    )
        .fetch_all(&mut **tx).await.map_err(internal("Failed to export invoice bindings"))?
        .into_iter().filter(|row| exported(&row.template_name)).map(|row| InvoiceBindingContract {
            later_columns: later_columns.remove(&(row.template_name.clone(), row.field_path.clone())).unwrap_or_default(),
            template_name: row.template_name, template_source_sha256: row.source_sha256,
            field_path: row.field_path, ordinal: row.ordinal, table: row.table_name, table_global: row.is_global,
            column: row.display_name, source_table: row.source_table,
            source_column: row.source_column, source_global: row.source_global, module_role: row.module_role,
        }).collect();
    templates.sort_by(|left, right| {
        (&left.name, &left.source_sha256).cmp(&(&right.name, &right.source_sha256))
    });
    Ok((templates, enabled, bindings))
}

async fn plan_templates(
    tx: &mut Transaction<'_, Postgres>,
    blueprint: &mut DocumentContract,
    operations: &mut Vec<BlueprintStep<DocumentOperation>>,
    installed: bool,
) -> Result<(), Status> {
    for template in &mut blueprint.templates {
        let existing = if installed {
            sqlx::query_as::<_, (i64, String)>(
                "SELECT id, input_table_name FROM doc_templates
                 WHERE schema_id = doc_library_schema_id() AND canonical_template_name = lower(btrim($1)) AND format = $2",
            ).bind(&template.name).bind(template.format).fetch_optional(&mut **tx).await.map_err(internal("Failed to inspect destination template"))?
        } else {
            None
        };
        let resolution = if let Some((template_id, input_table_name)) = existing {
            let version_id = sqlx::query_scalar!(
                "SELECT id FROM doc_versions WHERE template_id = $1 AND source_sha256 = $2 AND source_code = $3 AND renderer_version = $4 AND pdf_layout IS NOT DISTINCT FROM $5 ORDER BY version LIMIT 1",
                template_id, &template.source_sha256, &template.source_code, &template.renderer_version, template.pdf_layout.as_ref().map(sqlx::types::Json) as _,
            )
                .fetch_optional(&mut **tx).await.map_err(internal("Failed to inspect destination template revision"))?;
            if let Some(version_id) = version_id {
                // Reuse the library's suggestion when verifying the imported design.
                // Each installation retains its own reviewed root and bindings.
                template.input_table_name = input_table_name;
                TemplateResolution::Reuse {
                    template_id,
                    version_id,
                }
            } else {
                operations.push(BlueprintStep::Conflict {
                    resource: format!("template/{}", template.name),
                    detail: crate::i18n::text("server-document-setup-differs"),
                });
                continue;
            }
        } else {
            TemplateResolution::Create
        };
        operations.push(BlueprintStep::Execute(DocumentOperation::Template {
            template: template.clone(),
            resolution,
        }));
    }
    Ok(())
}

async fn plan_document_configuration(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: Option<i64>,
    target: &str,
    created_tables: &[&TableDeclaration],
    blueprint: &DocumentContract,
    operations: &mut Vec<BlueprintStep<DocumentOperation>>,
) -> Result<(), Status> {
    let (templates, enabled_templates, existing_bindings) = if let Some(schema_id) = schema_id {
        let table_ids = crate::catalog::repo::tables::ids_in_schema(&mut **tx, schema_id)
            .await
            .map_err(crate::error::internal)?;
        load_template_contracts(
            tx,
            schema_id,
            &table_ids.into_iter().collect(),
            true,
        )
        .await?
    } else {
        (Vec::new(), Vec::new(), Vec::new())
    };
    for binding in &existing_bindings {
        if blueprint
            .templates
            .iter()
            .any(|template| template.name == binding.template_name)
            && !blueprint.invoice_bindings.contains(binding)
        {
            operations.push(BlueprintStep::Conflict {
                resource: format!(
                    "profile/{target}/binding/{}/{}",
                    binding.template_name, binding.field_path
                ),
                detail: "existing document field binding differs".into(),
            });
        }
    }
    let template = |name: &str, hash: &str| {
        blueprint
            .templates
            .iter()
            .find(|template| {
                common::alias::canonical_table_name(&template.name)
                    == common::alias::canonical_table_name(name)
                    && template.source_sha256 == hash
            })
            .cloned()
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-24ac6c3d3fe0"))
    };
    for enabled in &blueprint.enabled_templates {
        let existing = enabled_templates.iter().find(|saved| {
            common::alias::canonical_table_name(&saved.template_name)
                == common::alias::canonical_table_name(&enabled.template_name)
        });
        let resource = format!(
            "profile/{target}/enabled-template/{}",
            enabled.template_name
        );
        if let Some(schema) = schema_id
            && sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM doc_templates
                                WHERE schema_id = $1 AND canonical_template_name = lower(btrim($2)))",
            ).bind(schema).bind(&enabled.template_name).fetch_one(&mut **tx).await.map_err(crate::error::database)?
        {
            operations.push(BlueprintStep::Conflict {
                resource,
                detail: crate::i18n::text("server-document-setup-differs"),
            });
            continue;
        }
        if let Some(row) = existing {
            let expected = template(&enabled.template_name, &enabled.template_source_sha256)?;
            operations.push(
                if row == enabled && templates.contains(&expected) {
                    BlueprintStep::Reuse {
                        resource,
                        detail: "identical template revision and table family are enabled".into(),
                    }
                } else {
                    BlueprintStep::Conflict {
                        resource,
                        detail: crate::i18n::text("server-document-setup-differs"),
                    }
                },
            );
        } else {
            operations.push(BlueprintStep::Execute(DocumentOperation::Enable {
                template: template(&enabled.template_name, &enabled.template_source_sha256)?,
                enabled: enabled.clone(),
                created: created_tables.iter().filter(|table| enabled.existing_tables.is_none() && !table.global && (
                    table.name == enabled.root_table || table.root_table.as_ref() == Some(&enabled.root_table)
                )).map(|table| table.name.clone()).collect(),
            }));
        }
    }
    for binding in &blueprint.invoice_bindings {
        if existing_bindings.contains(binding) {
            operations.push(BlueprintStep::Reuse {
                resource: format!(
                    "profile/{target}/binding/{}/{}",
                    binding.template_name, binding.field_path
                ),
                detail: "identical document field binding exists".into(),
            });
        } else {
            operations.push(BlueprintStep::Execute(DocumentOperation::Bind {
                template: template(&binding.template_name, &binding.template_source_sha256)?,
                binding: binding.clone(),
                attached: blueprint.enabled_templates.iter().any(|enabled| enabled.existing_tables.is_some()
                    && enabled.template_name == binding.template_name && enabled.template_source_sha256 == binding.template_source_sha256),
            }));
        }
    }
    Ok(())
}

async fn execute_template(
    tx: &mut Transaction<'_, Postgres>,
    template: &TemplateContract,
    resolution: &TemplateResolution,
) -> Result<BlueprintApplyResult, Status> {
    match resolution {
        TemplateResolution::Reuse {
            template_id,
            version_id,
        } => {
            let exists = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM doc_versions WHERE id = $1 AND template_id = $2) AS "exists!""#,
                version_id,
                template_id,
            ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !exists {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-001174427539",
                ));
            }
            Ok(BlueprintApplyResult {
                templates_reused: 1,
                ..Default::default()
            })
        }
        TemplateResolution::Create => {
            let template_id = sqlx::query_scalar!(
                "INSERT INTO doc_templates (template_name, input_table_name, format, created_by) VALUES ($1, $2, $3, NULL) RETURNING id",
                &template.name,
                &template.input_table_name,
                template.format as _,
            ).fetch_one(&mut **tx).await.map_err(internal("Failed to create imported template"))?;
            sqlx::query!(
                "INSERT INTO doc_versions (template_id, version, source_code, source_sha256, renderer_version, created_by, pdf_layout) VALUES ($1, 1, $2, $3, $4, NULL, $5)",
                template_id, &template.source_code, &template.source_sha256, &template.renderer_version, template.pdf_layout.as_ref().map(sqlx::types::Json) as _,
            )
                .execute(&mut **tx).await.map_err(internal("Failed to create imported template revision"))?;
            Ok(BlueprintApplyResult {
                templates_created: 1,
                ..Default::default()
            })
        }
    }
}

async fn resolve_template_ids(
    tx: &mut Transaction<'_, Postgres>,
    template: &TemplateContract,
) -> Result<HashMap<(String, String), (i64, i64)>, Status> {
    let ids = sqlx::query_as::<_, (i64, i64)>(
        "SELECT template.id AS template_id, version.id AS version_id FROM doc_templates template
         JOIN doc_versions version ON version.template_id = template.id
         WHERE template.canonical_template_name = lower(btrim($1)) AND template.format = $2
           AND template.schema_id = doc_library_schema_id()
           AND version.source_sha256 = $3 AND version.source_code = $4 AND version.renderer_version = $5 AND version.pdf_layout IS NOT DISTINCT FROM $6
         ORDER BY version.version LIMIT 1",
    )
    .bind(&template.name).bind(template.format).bind(&template.source_sha256).bind(&template.source_code)
    .bind(&template.renderer_version).bind(template.pdf_layout.as_ref().map(sqlx::types::Json))
        .fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-0f8363d78bcf"))?;
    Ok(HashMap::from([(
        (
            common::alias::canonical_table_name(&template.name),
            template.source_sha256.clone(),
        ),
        ids,
    )]))
}

async fn apply_enabled_templates(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    enabled_templates: &[EnabledTemplateContract],
    created: &[i64],
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    if enabled_templates.is_empty() {
        return Ok(());
    }
    for enabled in enabled_templates {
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
        let root_id = if enabled.root_global {
            for list in enabled.existing_tables.iter().flat_map(|tables| &tables.lists) {
                shared_table_id(tx, schema_id, &list.table_name, Place::List).await?;
            }
            shared_table_id(tx, 0, &enabled.root_table, Place::Main).await?
        } else {
            table_id(table_ids, false, &enabled.root_table)?
        };
        repo::ensure_enabled_template(
            tx,
            schema_id,
            template_id,
            version_id,
            &enabled.template_name,
            &enabled.input_table_name,
            root_id,
            enabled.existing_tables.as_ref(),
            created,
        )
        .await?;
        if let Some(rule) = &enabled.issue_closure {
            super::issue::set(tx, schema_id, template_id, Some(rule)).await?;
        }
    }
    Ok(())
}

async fn apply_invoice_bindings(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    invoice_bindings: &[InvoiceBindingContract],
    attached: bool,
    table_ids: &HashMap<(bool, String), i64>,
    template_ids: &HashMap<(String, String), (i64, i64)>,
) -> Result<(), Status> {
    for binding in invoice_bindings {
        let (_, template_revision_id) = template_ids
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
        let target_table_id = if binding.table_global {
            let place = if binding.field_path.contains("[]") { Place::List } else { Place::Main };
            shared_table_id(tx, 0, &binding.table, place).await?
        } else {
            table_id(table_ids, false, &binding.table)?
        };
        let target_column_id = find_display_column_id(tx, target_table_id, &binding.column).await?;
        let (source_table_id, source_column_id) =
            match (&binding.source_table, &binding.source_column) {
                (Some(table), Some(column)) => {
                    let table_id = linked_table_id(tx, table_ids, binding.source_global, table).await?;
                    (
                        Some(table_id),
                        Some(find_display_column_id(tx, table_id, column).await?),
                    )
                }
                (None, None) => (None, None),
                _ => {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-2ad36f3d502c",
                        &[("v0", format!("{}", binding.field_path))],
                    ));
                }
            };
        let mut later_column_ids = Vec::with_capacity(binding.later_columns.len());
        for step in &binding.later_columns {
            let table = linked_table_id(tx, table_ids, step.global, &step.table).await?;
            later_column_ids.push(find_display_column_id(tx, table, &step.column).await?);
        }
        repo::store_template_binding(
            tx,
            repo::ResolvedTemplateBinding {
                schema_id,
                template_revision_id,
                field_path: &binding.field_path,
                ordinal: binding.ordinal,
                table_id: target_table_id,
                column_id: target_column_id,
                source_table_id,
                source_column_id,
                later_column_ids,
                module_role: binding.module_role,
            },
            attached,
        )
        .await?;
    }
    Ok(())
}

async fn find_column_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical_name: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar!(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
        table_id,
        physical_name,
    ).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to resolve imported column"))?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-d7c30389fe8b", &[("v0", format!("{}", physical_name))]))
}

async fn find_display_column_id(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    display_name: &str,
) -> Result<i64, Status> {
    let columns = sqlx::query!(
        "SELECT id, display_name FROM table_definition_columns WHERE table_definition_id = $1 AND child_link_column_id IS NULL",
        table_id,
    ).fetch_all(&mut **tx).await
        .map_err(internal("Failed to resolve imported column"))?;
    columns.into_iter()
        .find(|row| common::alias::canonical_alias(&row.display_name) == common::alias::canonical_alias(display_name))
        .map(|row| row.id)
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-d7c30389fe8b", &[("v0", format!("{}", display_name))]))
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}
fn action(
    kind: BlueprintActionKind,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> ActionRecord {
    ActionRecord {
        action: kind,
        differences: None,
        resource: resource.into(),
        detail: detail.into(),
    }
}
fn table_id(ids: &BlueprintTableIds, global: bool, name: &str) -> Result<i64, Status> {
    ids.get(&(global, common::alias::canonical_table_name(name)))
        .copied()
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-1e6c49bb64fb",
                &[("v0", format!("{}", name))],
            )
        })
}

async fn shared_table_id(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    name: &str,
    place: Place,
) -> Result<i64, Status> {
    super::attached::table_id(tx, schema, name, place).await?.ok_or_else(|| crate::i18n::status_args(
        tonic::Code::FailedPrecondition, "server-document-input-table", &[("table", name.to_owned())],
    ))
}

/// A shared table that a shared one links to need not be in the file.
async fn linked_table_id(
    tx: &mut Transaction<'_, Postgres>,
    ids: &BlueprintTableIds,
    global: bool,
    name: &str,
) -> Result<i64, Status> {
    let missing = match table_id(ids, global, name) {
        Err(missing) if global => missing,
        found => return found,
    };
    sqlx::query_scalar("SELECT id FROM table_definitions WHERE is_global AND NOT deleted AND canonical_table_name = $1")
        .bind(common::alias::canonical_table_name(name)).fetch_optional(&mut **tx).await
        .map_err(internal("Failed to resolve a shared document table"))?.ok_or(missing)
}

pub(crate) async fn copy_bindings(
    tx: &mut Transaction<'_, Postgres>,
    context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    template_revision_id: i64,
    attached: bool,
) -> Result<(), Status> {
    let rows = sqlx::query_as::<_, (String, i32, i64, Option<ModuleColumnRole>)>(
        "SELECT field_path, ordinal, column_definition_id, module_role FROM doc_bindings
         WHERE schema_id = $1 AND template_version_id = $2 ORDER BY ordinal",
    ).bind(context.source_schema_id).bind(template_revision_id)
        .fetch_all(&mut **tx).await.map_err(internal("Failed to load copied document bindings"))?;
    let routes = repo::source_routes(tx, context.source_schema_id, template_revision_id).await?;
    for (field_path, ordinal, column, module_role) in rows {
        let (table_id, column_id) = copied_column(tx, context, column).await?;
        let mut sources = Vec::new();
        if let Some(route) = routes.get(&field_path) {
            if route.lost {
                return Err(repo::lost_column(tx, template_revision_id, attached, &field_path).await);
            }
            for step in &route.columns {
                sources.push(copied_column(tx, context, step.column).await?);
            }
        }
        repo::store_template_binding(
            tx,
            repo::ResolvedTemplateBinding {
                schema_id: context.target_schema_id,
                template_revision_id,
                field_path: &field_path,
                ordinal,
                table_id,
                column_id,
                source_table_id: sources.first().map(|(table, _)| *table),
                source_column_id: sources.first().map(|(_, column)| *column),
                later_column_ids: sources.iter().skip(1).map(|(_, column)| *column).collect(),
                module_role,
            },
            attached,
        )
        .await?;
    }
    Ok(())
}

/// The table and the ID of the same column in the copied profile. Shared tables
/// are not copied. Only copied and module tables keep their physical names, in a
/// table the profile already had the column is found by the name it has today.
async fn copied_column(
    tx: &mut Transaction<'_, Postgres>,
    context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    column_id: i64,
) -> Result<(i64, i64), Status> {
    let (source_id, table, global, module, physical, name) = sqlx::query_as::<_, (i64, String, bool, bool, String, String)>(
        "SELECT t.id, t.table_name, t.is_global,
                EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = t.id),
                c.physical_name, c.display_name
         FROM table_definition_columns c
         JOIN table_definitions t ON t.id = c.table_definition_id WHERE c.id = $1",
    ).bind(column_id).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
    if global {
        return Ok((source_id, column_id));
    }
    if let Some(copied) = context.table_id_map.get(&source_id) {
        return Ok((*copied, find_column_id(tx, *copied, &physical).await?));
    }
    let existing = copied_table_id(tx, context.target_schema_id, &table).await?;
    if module {
        return Ok((existing, find_column_id(tx, existing, &physical).await?));
    }
    let column = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND display_name = $2 AND child_link_column_id IS NULL",
    ).bind(existing).bind(&name).fetch_optional(&mut **tx).await.map_err(crate::error::database)?
        .ok_or_else(|| crate::i18n::status_args(
            tonic::Code::FailedPrecondition, "server-document-copy-column", &[("table", table), ("column", name)],
        ))?;
    Ok((existing, column))
}

pub(super) async fn copied_table_id(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    name: &str,
) -> Result<i64, Status> {
    crate::catalog::repo::tables::id_in_schema(&mut **tx, schema_id, name)
        .await
        .map_err(internal("Failed to resolve copied document table"))?
        .ok_or_else(|| crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-31871f2ef07c", &[("v0", format!("{}", name))]))
}

#[cfg(test)]
mod operation_tests {
    use super::*;

    #[test]
    fn document_bindings_require_module_qualified_roles() {
        for role in ["name", "tax_point_date", "account", "debit", "credit"] {
            let current = serde_json::json!({
                "template_name": "Invoice", "template_source_sha256": "abc", "field_path": "total",
                "ordinal": 3, "table": "invoices", "column": "17", "source_table": null,
                "source_column": null, "source_global": false, "module_role": format!("accounting:{role}"),
            });
            let binding: InvoiceBindingContract = serde_json::from_value(current.clone()).unwrap();
            assert_eq!(
                binding.module_role,
                Some(ModuleColumnRole::new("accounting", role).unwrap())
            );
            assert_eq!(serde_json::to_value(&binding).unwrap(), current);
            let mut obsolete = current.clone();
            obsolete.as_object_mut().unwrap().remove("module_role");
            obsolete["accounting_role"] = serde_json::json!(role);
            assert!(serde_json::from_value::<InvoiceBindingContract>(obsolete).is_err());
            for invalid in [role, "accounting:unknown", "unknown:debit"] {
                let mut invalid_binding = current.clone();
                invalid_binding["module_role"] = serde_json::json!(invalid);
                assert!(serde_json::from_value::<InvoiceBindingContract>(invalid_binding).is_err());
            }
            let mut conflicting = current.clone();
            conflicting["accounting_role"] = serde_json::json!(role);
            assert!(serde_json::from_value::<InvoiceBindingContract>(conflicting).is_err());
            let mut regular = current;
            regular["module_role"] = serde_json::Value::Null;
            let binding: InvoiceBindingContract = serde_json::from_value(regular.clone()).unwrap();
            assert!(binding.module_role.is_none());
            assert_eq!(serde_json::to_value(binding).unwrap(), regular);
        }
    }

    #[test]
    fn reused_template_version_identity_is_part_of_the_serialized_operation() {
        let template = TemplateContract {
            format: DocumentFormat::PlainText,
            name: "Invoice".into(),
            input_table_name: "invoice".into(),
            source_code: "Invoice".into(),
            source_sha256: sha256_hex(b"Invoice"),
            renderer_version: "test".into(),
            pdf_layout: None,
        };
        let operation = |version_id| {
            BlueprintStep::Execute(DocumentOperation::Template {
                template: template.clone(),
                resolution: TemplateResolution::Reuse {
                    template_id: 10,
                    version_id,
                },
            })
        };
        let first = operation(11);
        let replacement = operation(12);
        assert_eq!(
            serde_json::to_value(first.action()).unwrap(),
            serde_json::to_value(replacement.action()).unwrap()
        );
        assert_ne!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(replacement).unwrap()
        );
        let create = DocumentOperation::Template {
            template,
            resolution: TemplateResolution::Create,
        };
        assert_eq!(create.action().action, BlueprintActionKind::Create);
        assert!(create.phase() == BlueprintImportPhase::AfterTables);
        assert!(DocumentOperation::Initialize.phase() == BlueprintImportPhase::BeforeTables);
    }

    #[test]
    fn both_formats_share_a_root_with_independent_field_mappings() {
        let mut contract = DocumentContract {
            templates: Vec::new(), enabled_templates: Vec::new(), invoice_bindings: Vec::new(),
        };
        let tables: Vec<TableDeclaration> = serde_json::from_value(serde_json::json!([
            {"name": "Orders", "columns": [{"name": "Number", "field_type": "text"}]}
        ])).unwrap();
        let mut created = crate::capabilities::CreatedTables::default();
        created.insert(&tables[0], vec![crate::capabilities::CreatedColumn {
            name: "Number".into(), field_type: common::field_type::FieldType::Text, required: false, currency: None,
        }]);
        for (format, name, source, renderer) in [
            (DocumentFormat::PlainText, "Ticket", "{{number}}", common::text_template::VERSION),
            (DocumentFormat::Typst, "Invoice", r#"#let kompress_fields = ("number",)"#, "0.14.0"),
        ] {
            let hash = sha256_hex(source.as_bytes());
            contract.templates.push(TemplateContract {
                format, name: name.into(), input_table_name: "Suggested".into(), source_code: source.into(),
                source_sha256: hash.clone(), renderer_version: renderer.into(), pdf_layout: None,
            });
            contract.enabled_templates.push(EnabledTemplateContract {
                issue_closure: None, template_name: name.into(), template_source_sha256: hash.clone(),
                root_table: "Orders".into(), root_global: false, input_table_name: "Orders".into(),
                existing_tables: Some(common::proto::kompress::document_data::TextTemplateAttachment {
                    root_table: "Orders".into(), lists: Vec::new(),
                }),
            });
            contract.invoice_bindings.push(InvoiceBindingContract {
                template_name: name.into(), template_source_sha256: hash, field_path: "number".into(),
                ordinal: 0, table: "Orders".into(), table_global: false, column: "Number".into(),
                source_table: None, source_column: None, source_global: false, later_columns: Vec::new(), module_role: None,
            });
        }
        let settings = BlueprintSettings::from([(super::super::ID.into(), serde_json::to_value(&contract).unwrap())]);
        assert_eq!(DocumentBlueprint.decode(&settings).unwrap(), contract);
        DocumentBlueprint.validate(&settings).unwrap();
        DocumentBlueprint.validate_tables(&settings, &tables, &created).unwrap();
        contract.templates[0].format = DocumentFormat::Typst;
        assert!(validate_contract(&contract, &tables, &created).is_err());
    }

    #[test]
    fn document_bindings_validate_display_names_and_link_targets() {
        let source = "{{customer}}";
        let mut contract = DocumentContract {
            templates: vec![TemplateContract {
                format: DocumentFormat::PlainText,
                name: "Invoice".into(),
                input_table_name: "Invoices".into(),
                source_code: source.into(),
                source_sha256: sha256_hex(source.as_bytes()),
                renderer_version: crate::modules::documents::template::VERSION.into(),
                pdf_layout: None,
            }],
            enabled_templates: vec![EnabledTemplateContract {
                issue_closure: None,
                template_name: "Invoice".into(),
                template_source_sha256: sha256_hex(source.as_bytes()),
                root_table: "Invoices".into(),
                root_global: false,
                input_table_name: "Invoices".into(),
                existing_tables: None,
            }],
            invoice_bindings: serde_json::from_value(serde_json::json!([{
                "template_name": "Invoice", "template_source_sha256": sha256_hex(source.as_bytes()),
                "field_path": "customer", "ordinal": 0, "table": "Invoices",
                "column": "client reference", "source_table": "Customers",
                "source_column": "customer name", "source_global": true, "module_role": null
            }])).unwrap(),
        };
        let mut tables: Vec<TableDeclaration> = serde_json::from_value(serde_json::json!([
            {"name": "Invoices", "columns": [
                {"name": "Client reference", "field_type": "link(Customers)"}
            ]},
            {"name": "Customers", "global": true, "columns": [
                {"name": "Customer name", "field_type": "TEXT"}
            ]}
        ])).unwrap();
        let created_from = |tables: &[TableDeclaration]| {
            let mut created = crate::capabilities::CreatedTables::default();
            for table in tables {
                let columns = table.columns.iter().map(|column| crate::capabilities::CreatedColumn {
                    name: column.name.clone(),
                    field_type: column.field_type.clone().unwrap(),
                    required: column.required,
                    currency: None,
                }).collect();
                created.insert(table, columns);
            }
            created
        };
        let created = created_from(&tables);
        assert!(validate_contract(&contract, &tables, &created).is_ok());
        contract.invoice_bindings[0].column = "17".into();
        assert!(validate_contract(&contract, &tables, &created).is_err());
        contract.invoice_bindings[0].column = "Client reference".into();
        contract.invoice_bindings[0].source_column = Some("Unknown".into());
        assert!(validate_contract(&contract, &tables, &created).is_err());
        contract.invoice_bindings[0].source_column = Some("Customer name".into());
        let mut expected = contract.clone();
        expected.invoice_bindings[0].column = "CLIENT REFERENCE".into();
        expected.invoice_bindings[0].source_column = Some("CUSTOMER NAME".into());
        normalize_contract(&mut contract);
        normalize_contract(&mut expected);
        assert_eq!(contract, expected);
        // The template source shows only a subset of the bound fields.
        let mut extra = contract.invoice_bindings[0].clone();
        extra.field_path = "customer_name".into();
        extra.ordinal = 1;
        contract.invoice_bindings.push(extra);
        assert!(validate_contract(&contract, &tables, &created).is_ok());
        contract.invoice_bindings[1].field_path = "customer.name".into();
        let overlap = validate_contract(&contract, &tables, &created).unwrap_err();
        assert_eq!(overlap.metadata().get("kompress-message-key").unwrap(), "server-document-field-path-overlap");
        contract.invoice_bindings[1].field_path = "customer_name".into();
        let shown = contract.invoice_bindings.remove(0);
        let missing = validate_contract(&contract, &tables, &created).unwrap_err();
        assert_eq!(missing.metadata().get("kompress-message-key").unwrap(), "server-template-af794fb6a8bb");
        contract.invoice_bindings = vec![shown];
        tables[0].columns[0].field_type = Some(common::field_type::FieldType::Link("Other".into()));
        let created = created_from(&tables);
        assert!(validate_contract(&contract, &tables, &created).is_err());
    }
}
