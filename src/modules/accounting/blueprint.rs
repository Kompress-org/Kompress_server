use crate::capabilities::contracts::BlueprintActionKind;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::schema::ACCOUNT_FIELD_TYPE;
use super::{
    provision_accounts_system_table, provision_journal_system_table, register_account_catalog,
    require_account_catalog,
};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintApplyResult, BlueprintImportContext, BlueprintImportPhase,
    BlueprintOperation, BlueprintPlanContext, BlueprintSettings, BlueprintStep, BlueprintTableIds,
    ProfileBlueprint, TableContract,
};
use crate::table_script::DependencyAnalyzer;

pub(crate) struct AccountingBlueprint;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CurrencySettings {
    accounting_currency: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TableSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    accounting: Option<AccountingContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct AccountingContract {
    name: String,
    account: String,
    tax_point_date: String,
    debit: String,
    credit: String,
}

fn decode<T: serde::de::DeserializeOwned>(settings: &BlueprintSettings) -> Result<T, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })?)
    .map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-d619b923a684",
            &[("detail0", format!("{}", error))],
        )
    })
}

fn encode<T: Serialize>(settings: T) -> Result<BlueprintSettings, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })?)
    .map_err(|error| {
        crate::error::internal(format!("Failed to encode accounting blueprint: {error}"))
    })
}

fn decode_table(settings: &BlueprintSettings) -> Result<TableSettings, Status> {
    let owned = settings
        .iter()
        .filter(|(key, _)| AccountingBlueprint.table_fields().contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    decode(&owned)
}

impl ProfileBlueprint for AccountingBlueprint {
    type ImportOperation = AccountingOperation;
    fn fields(&self) -> &'static [&'static str] {
        &["accounting_currency"]
    }
    fn table_fields(&self) -> &'static [&'static str] {
        &["accounting"]
    }
    fn provisioned_local_tables(&self) -> &'static [&'static str] {
        super::tables::CATALOG_TABLES
    }

    fn accounting_currency(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        decode::<CurrencySettings>(settings)?
            .accounting_currency
            .as_deref()
            .map(|code| {
                crate::column_types::money::require_iso_currency_code(code)
                    .map_err(Status::invalid_argument)
            })
            .transpose()
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode::<CurrencySettings>(settings).map(|_| ())
    }

    fn normalize(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        encode(decode::<CurrencySettings>(&settings)?)
    }

    fn normalize_table(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        encode(decode::<TableSettings>(&settings)?)
    }

    fn validate_table(
        &self,
        table: &TableContract,
        settings: &BlueprintSettings,
    ) -> Result<(), Status> {
        let settings: TableSettings = decode(settings)?;
        let columns = table
            .columns
            .iter()
            .map(|column| column.physical_name.as_str())
            .collect::<std::collections::HashSet<_>>();
        if let Some(accounting) = &settings.accounting {
            for physical in [
                &accounting.name,
                &accounting.account,
                &accounting.tax_point_date,
                &accounting.debit,
                &accounting.credit,
            ] {
                if !columns.contains(physical.as_str()) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-1d920bd01f8e",
                        &[
                            ("v0", format!("{}", table.name)),
                            ("v1", format!("{}", physical)),
                        ],
                    ));
                }
            }
        }
        Ok(())
    }

    fn binding_column(
        &self,
        settings: &BlueprintSettings,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        use super::AccountingColumnRole;
        let crate::capabilities::contracts::ModuleColumnRole::Accounting(role) = role;
        let settings: TableSettings = decode(settings)?;
        Ok(settings.accounting.map(|accounting| match role {
            AccountingColumnRole::Name => accounting.name,
            AccountingColumnRole::TaxPointDate => accounting.tax_point_date,
            AccountingColumnRole::Account => accounting.account,
            AccountingColumnRole::Debit => accounting.debit,
            AccountingColumnRole::Credit => accounting.credit,
        }))
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let accounting_currency = sqlx::query_scalar::<_, Option<String>>(
            "SELECT accounting_currency
                FROM schemas
                WHERE id = $1",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to load profile currency"))?;
        encode(CurrencySettings {
            accounting_currency,
        })
    }

    async fn export_table(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table_id: i64,
    ) -> Result<BlueprintSettings, Status> {
        export_table(tx, table_id).await
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if !table_requires_account_catalog(table)? {
            return Ok(Vec::new());
        }
        let catalog_id = sqlx::query_scalar::<_, i64>(
            "SELECT table_definition_id
                FROM profile_account_definitions
                WHERE schema_id = $1",
        )
        .bind(schema_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal(
            "Failed to inspect blueprint account catalogue dependency",
        ))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-82fd426d89b2",
                &[("v0", format!("{}", table.name))],
            )
        })?;
        Ok(vec![(catalog_id, "ACCOUNT catalogue".to_string())])
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<AccountingOperation>>, Status> {
        plan(tx, context, settings).await
    }
}

async fn export_table(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<BlueprintSettings, Status> {
    let accounting = sqlx::query(
        r#"SELECT name_physical_column, account_physical_column, tax_point_date_physical_column,
                  debit_physical_column, credit_physical_column
           FROM table_accounting_definitions
           WHERE table_definition_id = $1"#,
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load accounting contract"))?
    .map(|row| AccountingContract {
        name: row.get("name_physical_column"),
        account: row.get("account_physical_column"),
        tax_point_date: row.get("tax_point_date_physical_column"),
        debit: row.get("debit_physical_column"),
        credit: row.get("credit_physical_column"),
    });
    encode(TableSettings { accounting })
}

async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    context: &BlueprintPlanContext<'_>,
    settings: &BlueprintSettings,
) -> Result<Vec<BlueprintStep<AccountingOperation>>, Status> {
    let source: CurrencySettings = decode(settings)?;
    let mut operations = Vec::new();
    let dependents = account_catalog_dependents(context.tables)?;
    let imports_catalog = context.tables.iter().any(|table| {
        !table.global
            && table
                .columns
                .iter()
                .any(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
    });
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('profile_account_definitions') IS NOT NULL")
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to inspect accounting storage"))?;
    let existing_catalog = match context.target_schema_id {
        Some(schema_id) if installed => sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1
                FROM profile_account_definitions account_catalog
                JOIN table_definitions definition
                  ON definition.id = account_catalog.table_definition_id
                WHERE account_catalog.schema_id = $1
                  AND definition.deleted = FALSE
            )",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to inspect destination account catalogue"))?,
        _ => false,
    };
    if !dependents.is_empty() && !imports_catalog && !existing_catalog {
        operations.push(BlueprintStep::Conflict {
            resource: format!("profile/{}/account-catalogue", context.target_profile_name),
            detail: crate::i18n::text_args(
                "server-detail-1adda1af1f24",
                &[("v0", format!("{}", dependents.join(", ")))],
            ),
        });
    }
    if let Some(schema_id) = context.target_schema_id {
        let target: Option<String> = sqlx::query_scalar(
            "SELECT accounting_currency
            FROM schemas
            WHERE id = $1",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to inspect destination profile"))?;
        if target.is_none() {
            operations.push(BlueprintStep::Execute(AccountingOperation::SetCurrency {
                currency: source.accounting_currency.clone(),
            }));
        } else if blueprint_requires_accounting(context.tables)?
            && target != source.accounting_currency
        {
            operations.push(BlueprintStep::Conflict {
                resource: format!(
                    "profile/{}/accounting_currency",
                    context.target_profile_name
                ),
                detail: crate::i18n::text_args(
                    "server-detail-0d19d470ccac",
                    &[
                        ("v0", format!("{:?}", source.accounting_currency)),
                        ("v1", format!("{:?}", target)),
                    ],
                ),
            });
        }
    }
    if context.target_schema_id.is_none() {
        operations.push(BlueprintStep::Execute(AccountingOperation::SetCurrency {
            currency: source.accounting_currency.clone(),
        }));
    }
    let copies_catalog = context.tables.iter().any(|table| {
        !table.global
            && table.create
            && table
                .columns
                .iter()
                .any(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
    });
    if copies_catalog || blueprint_requires_accounts_system_table(context.tables) {
        operations.push(BlueprintStep::Execute(AccountingOperation::Provision {
            currency: source.accounting_currency,
        }));
    }
    for table in context.created_tables.iter().filter(|table| !table.global) {
        if let Some(column) = table
            .columns
            .iter()
            .find(|column| column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE))
        {
            operations.push(BlueprintStep::Execute(
                AccountingOperation::RegisterCatalog {
                    table: (*table).clone(),
                    column_alias: column.display_name.clone(),
                },
            ));
        }
    }
    if !dependents.is_empty() {
        operations.push(BlueprintStep::Execute(AccountingOperation::RequireCatalog));
    }
    for table in context.created_tables {
        let settings = decode_table(&table.settings)?;
        if settings.accounting.is_some() {
            operations.push(BlueprintStep::Execute(
                AccountingOperation::RestoreDefinitions {
                    table: (*table).clone(),
                    settings,
                },
            ));
        }
    }
    Ok(operations)
}

#[derive(Serialize)]
pub(crate) enum AccountingOperation {
    SetCurrency {
        currency: Option<String>,
    },
    Provision {
        currency: Option<String>,
    },
    RegisterCatalog {
        table: TableContract,
        column_alias: String,
    },
    RequireCatalog,
    RestoreDefinitions {
        table: TableContract,
        settings: TableSettings,
    },
}

impl BlueprintOperation for AccountingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::SetCurrency { .. } | Self::Provision { .. } => BlueprintImportPhase::BeforeTables,
            Self::RegisterCatalog { .. } | Self::RequireCatalog => {
                BlueprintImportPhase::TablesCreated
            }
            Self::RestoreDefinitions { .. } => BlueprintImportPhase::AfterTables,
        }
    }

    fn action(&self) -> BlueprintAction {
        match self {
            Self::SetCurrency { currency } => action(
                BlueprintActionKind::Add,
                "profile/accounting_currency",
                crate::i18n::text_args(
                    "server-detail-ccd08f066b95",
                    &[("v0", format!("{:?}", currency))],
                ),
            ),
            Self::Provision { .. } => action(
                BlueprintActionKind::Add,
                "profile/accounting-system-tables",
                "ensure accounting journal and ledger accounts",
            ),
            Self::RegisterCatalog { table, .. } => action(
                BlueprintActionKind::Add,
                format!("table/{}/account-catalogue", table.name),
                "register the imported ACCOUNT catalogue",
            ),
            Self::RequireCatalog => action(
                BlueprintActionKind::Reuse,
                "profile/account-catalogue",
                "require the account catalogue used by imported tables",
            ),
            Self::RestoreDefinitions { table, .. } => action(
                BlueprintActionKind::Add,
                format!("table/{}/accounting", table.name),
                "restore accounting definitions",
            ),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        let mut provisioned = BlueprintTableIds::new();
        match self {
            Self::SetCurrency { currency } => {
                // Planned for a profile without a currency; one set since then
                // is never overwritten.
                let updated = sqlx::query(
                    "UPDATE schemas SET accounting_currency = $2 WHERE id = $1 AND accounting_currency IS NULL",
                )
                .bind(context.target_schema_id)
                .bind(currency)
                .execute(&mut **tx)
                .await
                .map_err(internal("Failed to import profile currency"))?;
                if updated.rows_affected() != 1 {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-d7b24c6abe33",
                    ));
                }
            }
            Self::Provision { currency } => {
                provision_journal_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    currency.as_deref(),
                )
                .await?;
                provision_accounts_system_table(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                )
                .await?;
                let id = sqlx::query_scalar::<_, i64>(
                    "SELECT id FROM table_definitions
                     WHERE schema_id = $1 AND canonical_table_name = $2 AND is_global = FALSE AND deleted = FALSE",
                ).bind(context.target_schema_id).bind(common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME))
                    .fetch_optional(&mut **tx).await.map_err(internal("Failed to find provisioned ledger accounts table"))?
                    .ok_or_else(|| crate::error::internal("Provisioned ledger accounts table is missing"))?;
                provisioned.insert(
                    (
                        false,
                        common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME),
                    ),
                    id,
                );
            }
            Self::RegisterCatalog {
                table,
                column_alias,
            } => {
                register_account_catalog(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    context.table_id(table)?,
                    &table.name,
                    column_alias,
                )
                .await?;
            }
            Self::RequireCatalog => {
                require_account_catalog(tx, context.target_schema_id).await?;
            }
            Self::RestoreDefinitions { table, settings } => {
                insert_accounting_contracts(tx, context.table_id(table)?, &table.name, settings)
                    .await?
            }
        }
        Ok(BlueprintApplyResult {
            table_ids: provisioned,
            ..Default::default()
        })
    }
}

fn is_provisioned_profile_system_table(global: bool, name: &str) -> bool {
    !global
        && common::alias::canonical_table_name(name)
            == common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME)
}

fn blueprint_requires_accounting(tables: &[TableContract]) -> Result<bool, Status> {
    for table in tables.iter().filter(|table| !table.global && table.create) {
        let settings = decode_table(&table.settings)?;
        if settings.accounting.is_some()
            || table.columns.iter().any(|column| {
                column.field_type.eq_ignore_ascii_case(ACCOUNT_FIELD_TYPE)
                    || column.field_type.eq_ignore_ascii_case("MONEY")
            })
            || table.links.iter().any(|link| {
                is_provisioned_profile_system_table(link.target_global, &link.target_table)
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn table_requires_account_catalog(table: &TableContract) -> Result<bool, Status> {
    if table.global {
        return Ok(false);
    }
    let settings = decode_table(&table.settings)?;
    if settings.accounting.is_some()
        || table
            .links
            .iter()
            .any(|link| is_provisioned_profile_system_table(link.target_global, &link.target_table))
    {
        return Ok(true);
    }
    let analyzer = DependencyAnalyzer::new(0);
    for script in &table.scripts {
        if analyzer
            .analyze_script_dependencies(&script.script)
            .map_err(Status::from)?
            .iter()
            .any(|dependency| {
                is_provisioned_profile_system_table(false, &dependency.name_in_script)
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn account_catalog_dependents(tables: &[TableContract]) -> Result<Vec<String>, Status> {
    let mut names = Vec::new();
    for table in tables {
        if table_requires_account_catalog(table)? {
            names.push(table.name.clone());
        }
    }
    Ok(names)
}

fn blueprint_requires_accounts_system_table(tables: &[TableContract]) -> bool {
    tables
        .iter()
        .filter(|table| !table.global && table.create)
        .any(|table| {
            table.links.iter().any(|link| {
                is_provisioned_profile_system_table(link.target_global, &link.target_table)
            })
        })
}

async fn insert_accounting_contracts(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    table_name: &str,
    settings: &TableSettings,
) -> Result<(), Status> {
    if let Some(accounting) = &settings.accounting {
        crate::modules::accounting::register_accounting_definition(
            tx,
            table_id,
            &accounting.name,
            &accounting.account,
            &accounting.tax_point_date,
            &accounting.debit,
            &accounting.credit,
        )
        .await?;
    }
    Ok(())
}

fn action(
    action: BlueprintActionKind,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> BlueprintAction {
    BlueprintAction {
        action,
        resource: resource.into(),
        detail: detail.into(),
    }
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::contracts::{LinkContract, ScriptContract};

    #[test]
    fn the_currency_setting_is_the_planned_accounting_currency() {
        let currency = |value: serde_json::Value| {
            AccountingBlueprint.accounting_currency(&BlueprintSettings::from([(
                "accounting_currency".into(),
                value,
            )]))
        };
        assert_eq!(currency("CZK".into()).unwrap(), Some(rusty_money::iso::CZK));
        assert_eq!(currency(serde_json::Value::Null).unwrap(), None);
        assert_eq!(
            currency("XYZ".into()).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn typed_binding_roles_resolve_physical_columns() {
        use super::super::AccountingColumnRole;
        use crate::capabilities::contracts::ModuleColumnRole;

        let settings = encode(TableSettings {
            accounting: Some(AccountingContract {
                name: "17".into(),
                account: "3".into(),
                tax_point_date: "24".into(),
                debit: "8".into(),
                credit: "5".into(),
            }),
        })
        .unwrap();
        let empty = encode(TableSettings { accounting: None }).unwrap();
        for (role, column) in [
            (AccountingColumnRole::Name, "17"),
            (AccountingColumnRole::TaxPointDate, "24"),
            (AccountingColumnRole::Account, "3"),
            (AccountingColumnRole::Debit, "8"),
            (AccountingColumnRole::Credit, "5"),
        ] {
            let role = ModuleColumnRole::Accounting(role);
            assert_eq!(
                AccountingBlueprint
                    .binding_column(&settings, role)
                    .unwrap()
                    .as_deref(),
                Some(column)
            );
            assert_eq!(
                AccountingBlueprint.binding_column(&empty, role).unwrap(),
                None
            );
        }
    }

    fn table(name: &str, create: bool) -> TableContract {
        TableContract {
            name: name.to_string(),
            global: false,
            create,
            root_table: None,
            columns_json: serde_json::json!([]),
            indexes_json: serde_json::json!([]),
            row_display_columns: Vec::new(),
            default_currency: None,
            columns: Vec::new(),
            links: Vec::new(),
            projections: Vec::new(),
            validations: Vec::new(),
            scripts: Vec::new(),
            settings: serde_json::from_value(serde_json::json!({ "accounting": null })).unwrap(),
        }
    }

    #[test]
    fn account_catalog_dependencies_include_accounting_and_ledger_links() {
        let mut source = table("entries", true);
        assert!(!table_requires_account_catalog(&source).unwrap());
        source.settings = encode(TableSettings {
            accounting: Some(AccountingContract {
                name: "1".into(),
                account: "2".into(),
                tax_point_date: "3".into(),
                debit: "4".into(),
                credit: "5".into(),
            }),
        })
        .unwrap();
        assert!(table_requires_account_catalog(&source).unwrap());
        source.settings = encode(TableSettings { accounting: None }).unwrap();
        source.links.push(LinkContract {
            physical_column: "1".into(),
            target_global: false,
            target_table: "LEDGER_ACCOUNTS".into(),
        });
        assert!(table_requires_account_catalog(&source).unwrap());
        assert!(blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
        source.links[0].target_global = true;
        assert!(!table_requires_account_catalog(&source).unwrap());
        assert!(!blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
    }

    #[test]
    fn account_catalog_dependencies_include_executable_ledger_script_references() {
        let mut source = table("report", true);
        source.scripts.push(ScriptContract {
            target_column: "1".into(),
            target_column_type: "text".into(),
            script: "(steel_get_column \"ledger_accounts\" \"id\")".into(),
            description: None,
        });
        assert!(table_requires_account_catalog(&source).unwrap());
        source.scripts[0].script = "; ledger_accounts\n1".into();
        assert!(!table_requires_account_catalog(&source).unwrap());
    }
}
