use common::field_type::{AccountingField, FieldType};
use crate::capabilities::contracts::BlueprintActionKind;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use super::schema::{
    ACCOUNTING_CREDIT_COLUMN, ACCOUNTING_DEBIT_COLUMN, ACCOUNTING_NAME_COLUMN,
    ACCOUNTING_TAX_POINT_DATE_COLUMN,
};
use super::{
    provision_accounts_system_table, provision_journal_system_table, require_account_catalog,
};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintApplyResult, BlueprintImportContext, BlueprintImportPhase,
    BlueprintOperation, BlueprintPlanContext, BlueprintStep, BlueprintTableIds,
    ProfileBlueprint, TableContract,
};
use common::blueprint::{BlueprintSettings, TableDeclaration};
use crate::table_script::DependencyAnalyzer;
use common::system_column::ACCOUNT_API_COLUMN;

const ACCOUNTING: FieldType = FieldType::Accounting(AccountingField::Accounting);
const ACCOUNT: FieldType = FieldType::Accounting(AccountingField::Account);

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
        table: &TableDeclaration,
        role: crate::capabilities::contracts::ModuleColumnRole,
    ) -> Result<Option<String>, Status> {
        use super::AccountingColumnRole;
        let crate::capabilities::contracts::ModuleColumnRole::Accounting(role) = role;
        if !table.has_column_type(&ACCOUNTING) {
            return Ok(None);
        }
        let accounting_col = table.columns.iter().find(|column| {
            column
                .field_type
                .as_ref()
                .is_some_and(|declared| declared.same_type(&ACCOUNTING))
        });
        if let Some(binding) = accounting_col.and_then(|column| column.accounting.as_ref()) {
            match role {
                AccountingColumnRole::Name => {
                    if let Some(name) = &binding.name_column {
                        return Ok(Some(name.clone()));
                    }
                }
                AccountingColumnRole::TaxPointDate => {
                    if let Some(date) = &binding.tax_point_date_column {
                        return Ok(Some(date.clone()));
                    }
                }
                _ => {}
            }
        }
        let generated = match role {
            AccountingColumnRole::Name => ACCOUNTING_NAME_COLUMN,
            AccountingColumnRole::TaxPointDate => ACCOUNTING_TAX_POINT_DATE_COLUMN,
            AccountingColumnRole::Account => ACCOUNT_API_COLUMN,
            AccountingColumnRole::Debit => ACCOUNTING_DEBIT_COLUMN,
            AccountingColumnRole::Credit => ACCOUNTING_CREDIT_COLUMN,
        };
        Ok(Some(table.generated_name(generated).to_owned()))
    }

    fn creates_before(&self, earlier: &TableDeclaration, later: &TableDeclaration) -> bool {
        // An account catalogue registers when its table is created, and the
        // tables posting to it require it then.
        !earlier.global
            && earlier.has_column_type(&ACCOUNT)
            && !later.has_column_type(&ACCOUNT)
            && declaration_requires_account_catalog(later).unwrap_or(true)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let accounting_currency = crate::catalog::repo::profiles::accounting_currency_by_id(
            &mut **tx,
            schema_id,
        )
        .await
        .and_then(crate::catalog::repo::required)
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
        if !contract_requires_account_catalog(table)? {
            return Ok(Vec::new());
        }
        let catalog_id = sqlx::query_scalar!(
            "SELECT table_definition_id
                FROM profile_account_definitions
                WHERE schema_id = $1",
            schema_id,
        )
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
    let accounting = sqlx::query!(
        r#"SELECT name_physical_column, account_physical_column, tax_point_date_physical_column,
                  debit_physical_column, credit_physical_column
           FROM table_accounting_definitions
           WHERE table_definition_id = $1"#,
        table_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal("Failed to load accounting contract"))?
    .map(|row| AccountingContract {
        name: row.name_physical_column,
        account: row.account_physical_column,
        tax_point_date: row.tax_point_date_physical_column,
        debit: row.debit_physical_column,
        credit: row.credit_physical_column,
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
    let imports_catalog = context
        .tables
        .iter()
        .any(|table| !table.global && table.has_column_type(&ACCOUNT));
    let installed: bool =
        sqlx::query_scalar!(r#"SELECT to_regclass('profile_account_definitions') IS NOT NULL AS "installed!""#)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to inspect accounting storage"))?;
    let existing_catalog = match context.target_schema_id {
        Some(schema_id) if installed => sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1
                FROM profile_account_definitions account_catalog
                JOIN table_definitions definition
                  ON definition.id = account_catalog.table_definition_id
                WHERE definition.deleted = FALSE AND account_catalog.schema_id = $1
            ) AS "exists!""#,
            schema_id,
        )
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
        let target: Option<String> = crate::catalog::repo::profiles::accounting_currency_by_id(
            &mut **tx,
            schema_id,
        )
        .await
        .and_then(crate::catalog::repo::required)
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
    // Creating the tables registers their catalogue and accounting roles
    // itself; the system tables are provisioned first so the journal takes
    // the blueprint's currency and links to the ledger resolve.
    let copies_catalog = context.tables.iter().any(|table| {
        !table.global && table.create && table.has_column_type(&ACCOUNT)
    });
    if copies_catalog || blueprint_requires_accounts_system_table(context.tables) {
        operations.push(BlueprintStep::Execute(AccountingOperation::Provision {
            currency: source.accounting_currency,
        }));
    }
    if !dependents.is_empty() {
        operations.push(BlueprintStep::Execute(AccountingOperation::RequireCatalog));
    }
    Ok(operations)
}

#[derive(Serialize)]
pub(crate) enum AccountingOperation {
    SetCurrency { currency: Option<String> },
    Provision { currency: Option<String> },
    RequireCatalog,
}

impl BlueprintOperation for AccountingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::SetCurrency { .. } | Self::Provision { .. } => BlueprintImportPhase::BeforeTables,
            Self::RequireCatalog => BlueprintImportPhase::TablesCreated,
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
            Self::RequireCatalog => action(
                BlueprintActionKind::Reuse,
                "profile/account-catalogue",
                "require the account catalogue used by imported tables",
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
            Self::SetCurrency {
                currency: Some(currency),
            } => {
                crate::capabilities::runtime::configuration::set_accounting_currency(
                    tx,
                    context.target_schema_id,
                    currency,
                )
                .await?;
            }
            Self::SetCurrency { currency: None } => {}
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
                let id = crate::catalog::repo::tables::local_id_in_schema(
                    &mut **tx,
                    context.target_schema_id,
                    super::LEDGER_ACCOUNTS_TABLE_NAME,
                )
                .await
                .map_err(internal("Failed to find provisioned ledger accounts table"))?
                .ok_or_else(|| crate::error::internal("Provisioned ledger accounts table is missing"))?;
                provisioned.insert(
                    (
                        false,
                        common::alias::canonical_table_name(super::LEDGER_ACCOUNTS_TABLE_NAME),
                    ),
                    id,
                );
            }
            Self::RequireCatalog => {
                require_account_catalog(tx, context.target_schema_id).await?;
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

fn blueprint_requires_accounting(tables: &[TableDeclaration]) -> Result<bool, Status> {
    Ok(tables
        .iter()
        .filter(|table| !table.global && table.create)
        .any(|table| {
            table.has_column_type(&ACCOUNTING)
                || table.has_column_type(&ACCOUNT)
                || table.has_column_type(&FieldType::Money)
                || links_ledger(table)
        }))
}

/// Whether a declared local table links to the provisioned ledger. Links
/// resolve local tables first, so a local table's link to it is that one.
fn links_ledger(table: &TableDeclaration) -> bool {
    !table.global
        && table
            .link_targets()
            .any(|target| is_provisioned_profile_system_table(false, target))
}

fn declaration_requires_account_catalog(table: &TableDeclaration) -> Result<bool, Status> {
    if table.global {
        return Ok(false);
    }
    if table.has_column_type(&ACCOUNTING) || links_ledger(table) {
        return Ok(true);
    }
    scripts_read_ledger(table.scripts.iter().map(|script| script.script.as_str()))
}

fn contract_requires_account_catalog(table: &TableContract) -> Result<bool, Status> {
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
    scripts_read_ledger(table.scripts.iter().map(|script| script.script.as_str()))
}

fn scripts_read_ledger<'a>(scripts: impl Iterator<Item = &'a str>) -> Result<bool, Status> {
    let analyzer = DependencyAnalyzer::new(0);
    for script in scripts {
        if analyzer
            .analyze_script_dependencies(script)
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

fn account_catalog_dependents(tables: &[TableDeclaration]) -> Result<Vec<String>, Status> {
    let mut names = Vec::new();
    for table in tables {
        if declaration_requires_account_catalog(table)? {
            names.push(table.name.clone());
        }
    }
    Ok(names)
}

fn blueprint_requires_accounts_system_table(tables: &[TableDeclaration]) -> bool {
    tables
        .iter()
        .filter(|table| !table.global && table.create)
        .any(|table| links_ledger(table) || table.has_column_type(&ACCOUNTING))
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
        differences: None,
    }
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::blueprint::ScriptDeclaration;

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

    fn declaration(name: &str, columns: &[(&str, &str)]) -> TableDeclaration {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "columns": columns
                .iter()
                .map(|(name, field_type)| serde_json::json!({ "name": name, "field_type": field_type }))
                .collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    #[test]
    fn typed_binding_roles_resolve_generated_display_names() {
        use super::super::AccountingColumnRole;
        use crate::capabilities::contracts::ModuleColumnRole;

        let mut entries = declaration("entries", &[("accounting", "accounting")]);
        entries
            .generated_aliases
            .insert("debit".into(), "Debit side".into());
        let plain = declaration("entries", &[("Debit", "money")]);
        for (role, column) in [
            (AccountingColumnRole::Name, "name"),
            (AccountingColumnRole::TaxPointDate, "tax_point_date"),
            (AccountingColumnRole::Account, "account"),
            (AccountingColumnRole::Debit, "Debit side"),
            (AccountingColumnRole::Credit, "credit"),
        ] {
            let role = ModuleColumnRole::Accounting(role);
            assert_eq!(
                AccountingBlueprint
                    .binding_column(&entries, role)
                    .unwrap()
                    .as_deref(),
                Some(column)
            );
            assert_eq!(
                AccountingBlueprint.binding_column(&plain, role).unwrap(),
                None
            );
        }
    }

    #[test]
    fn account_catalogues_are_created_before_the_tables_that_post_to_them() {
        let accounts = declaration("accounts", &[("Account", "account")]);
        let entries = declaration("entries", &[("accounting", "accounting")]);
        let notes = declaration("notes", &[("Text", "text")]);
        assert!(AccountingBlueprint.creates_before(&accounts, &entries));
        assert!(!AccountingBlueprint.creates_before(&entries, &accounts));
        assert!(!AccountingBlueprint.creates_before(&accounts, &notes));
    }

    #[test]
    fn account_catalog_dependencies_include_accounting_and_ledger_links() {
        let mut source = declaration("entries", &[("Text", "text")]);
        assert!(!declaration_requires_account_catalog(&source).unwrap());
        source.columns = declaration("entries", &[("accounting", "accounting")]).columns;
        assert!(declaration_requires_account_catalog(&source).unwrap());
        source.columns = declaration("entries", &[("Account", "link(LEDGER_ACCOUNTS)")]).columns;
        assert!(declaration_requires_account_catalog(&source).unwrap());
        assert!(blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
        source.global = true;
        assert!(!declaration_requires_account_catalog(&source).unwrap());
        assert!(!blueprint_requires_accounts_system_table(
            std::slice::from_ref(&source)
        ));
    }

    #[test]
    fn account_catalog_dependencies_include_executable_ledger_script_references() {
        let mut source = declaration("report", &[("Text", "text")]);
        source.scripts.push(ScriptDeclaration {
            column: "Text".into(),
            script: "(steel_get_column \"ledger_accounts\" \"id\")".into(),
            description: None,
            display_equation: None,
            enforcement: Default::default(),
        });
        assert!(declaration_requires_account_catalog(&source).unwrap());
        source.scripts[0].script = "; ledger_accounts\n1".into();
        assert!(!declaration_requires_account_catalog(&source).unwrap());
    }
}
